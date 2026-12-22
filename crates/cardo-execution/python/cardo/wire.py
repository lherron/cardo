"""A cardo kernel's wire, from Python (docs/cardo-programs-v1.md §4.2).

    client = wire.connect(socket_path, program=program)
    result = client.call("graph.inspect", {"graph": "d-1"})
    rows, fence = client.query("d-1", type="metric")
    for change in client.watch("d-1", type="metric"):
        ...
    metrics = client.open_watch("d-1", type="metric")
    ledgers = client.open_watch("d-1", type="ledger")
    events = client.open_follow("mail.events", after=stored_cursor)
    got = client.wait([metrics, ledgers, events], timeout=30)   # (stream, value) or None
    child = wire.over(child_stdout_fd, child_stdin_fd)   # no reconnect, no watch

`client` and `caller` are the wire's attribution labels: when given, every
request carries them beside `id`, `op` and `args`, and the kernel's request
log names them. They are labels, not identity; admission is the host's.

Standard library only; nothing is read from the environment. Every wait is
a select of at most one second on a buffered reader, so with a `program`
each tick writes its alive line and raises Stopped once stdin has closed.
Nothing is retried for the caller: a call whose reply was lost raises, and
its outcome is unknown. A client is used from one thread.
"""

import json
import os
import select
import socket
import time
from collections import namedtuple
from collections.abc import Mapping

from cardo import local

__all__ = [
    "connect", "over", "Client", "Watch", "Follow", "Change", "Event", "Rows",
    "Refused", "CallTimeout", "Disconnected", "ProtocolViolation",
]

TICK = 1.0
BACKOFF_FIRST = 0.1
BACKOFF_MAX = 5.0
ROTATE_BYTES = 16 * 1024 * 1024
READ_CHUNK = 65536


class Refused(Exception):
    """The kernel refused a request. A subclass names its code as `code`."""

    code = None

    def __init__(self, message, details=None, *, request_id=None, code=None):
        super().__init__(message)
        self.message = message
        self.details = details if details is not None else {}
        self.request_id = request_id
        if code is not None:
            self.code = code

    def __str__(self):
        return f"{self.code}: {self.message}"


class CallTimeout(Exception):
    """No reply within the call's timeout. The call's outcome is unknown."""


class Disconnected(Exception):
    """The connection failed or closed before the reply arrived."""


class ProtocolViolation(Exception):
    """The kernel sent a line that is not a reply to this request."""


Rows = namedtuple("Rows", "rows fence")
Event = namedtuple("Event", "kind source cursor row details")


class Change(namedtuple("Change", "reset rows upsert remove fence cursor receipt_id cause")):
    """One step of a watch. On a reset, `rows` is the whole set and replaces
    the caller's; otherwise apply `upsert` (full rows) and `remove` (ids)."""

    __slots__ = ()


def _reset(result):
    return Change(True, list(result.get("rows") or []), [], [], result.get("fence"),
                  result.get("cursor"), None, None)


def _diff(diff):
    if diff.get("reset"):
        return _reset(diff)
    return Change(False, [], list(diff.get("upsert") or []), list(diff.get("remove") or []),
                  diff.get("fence"), diff.get("cursor"), diff.get("receipt_id"), diff.get("cause"))


# --- waits ------------------------------------------------------------------


def _stopped():
    from cardo import Stopped
    return Stopped()


class _Waits:
    """The bounded wait: one tick of at most a second, alive and Stopped."""

    def __init__(self, program):
        self.program = program

    def tick(self):
        if self.program is not None:
            if self.program.stopping:
                raise _stopped()
            self.program.alive()

    def span(self, limit):
        """At most `limit`, ending when the program's next alive line is due,
        so lines stay a second apart however a wait's ticks fall."""
        last = getattr(self.program, "_last_alive", None)
        if last is None:
            return limit
        return min(limit, max(0.0, last + TICK - time.monotonic()) + 0.001)

    def sleep(self, seconds):
        deadline = time.monotonic() + seconds
        while True:
            self.tick()
            left = deadline - time.monotonic()
            if left <= 0:
                return
            time.sleep(self.span(min(TICK, left)))


class _Expired(Exception):
    pass


class _Transport:
    """Lines over a read descriptor and a write descriptor, each wait a
    select of at most one tick. `deadline` None waits until the line comes."""

    def __init__(self, read_fd, write_fd, waits, closer):
        self.read_fd, self.write_fd = read_fd, write_fd
        self.sock = read_fd if isinstance(read_fd, socket.socket) else None
        self.waits = waits
        self.buffer = bytearray()
        # How much of the buffer is known to hold no newline, so a large line
        # arriving in many reads is scanned once rather than from the start
        # after every read. Reads only append to the buffer.
        self.scanned = 0
        self.closer = closer
        self.closed = False

    def _read(self):
        if self.sock is not None:
            return self.sock.recv(READ_CHUNK)
        return os.read(self.read_fd, READ_CHUNK)

    def _wait(self, read, deadline):
        self.waits.tick()
        span = TICK if deadline is None else min(TICK, deadline - time.monotonic())
        if span <= 0:
            raise _Expired()
        span = self.waits.span(span)
        fds = [self.read_fd] if read else []
        wfds = [] if read else [self.write_fd]
        try:
            ready = select.select(fds, wfds, [], span)
        except (OSError, ValueError) as error:
            raise Disconnected(f"select failed: {error}") from None
        return bool(ready[0] or ready[1])

    def write_line(self, data, deadline):
        view = memoryview(data)
        while view:
            if not self._wait(False, deadline):
                continue
            try:
                sent = self.sock.send(view) if self.sock else os.write(self.write_fd, view)
            except BlockingIOError:
                continue
            except OSError as error:
                raise Disconnected(f"write failed: {error}") from None
            view = view[sent:]

    def read_line(self, deadline):
        while True:
            line = self.take_line()
            if line is not None:
                return line
            if not self._wait(True, deadline):
                continue
            try:
                chunk = self._read()
            except BlockingIOError:
                continue
            except OSError as error:
                raise Disconnected(f"read failed: {error}") from None
            if not chunk:
                raise Disconnected("the kernel closed the connection")
            self.buffer += chunk

    def take_line(self):
        """A whole buffered line, or None."""
        end = self.buffer.find(b"\n", self.scanned)
        if end < 0:
            self.scanned = len(self.buffer)
            return None
        line = bytes(self.buffer[:end])
        del self.buffer[:end + 1]
        self.scanned = 0
        return line

    def fill(self):
        """One read of what select said is ready; False at EOF."""
        try:
            chunk = self._read()
        except BlockingIOError:
            return True
        except OSError:
            return False
        self.buffer += chunk
        return bool(chunk)

    def close(self):
        if not self.closed:
            self.closed = True
            self.closer()

    def hung_up(self):
        """Whether the peer has already closed an idle socket. A pipe cannot
        be peeked, so it answers False and the call finds out."""
        sock = self.sock
        if sock is None or self.buffer:
            return False
        try:
            if not select.select([sock], [], [], 0)[0]:
                return False
            return sock.recv(1, socket.MSG_PEEK) == b""
        except BlockingIOError:
            return False
        except OSError:
            return True


def _socket_transport(path, waits):
    try:
        sock = local.connect(path)
    except OSError as error:
        raise Disconnected(f"cannot connect to {path}: {error}") from None
    sock.setblocking(False)
    return _Transport(sock, sock, waits, sock.close)


# --- transcript -------------------------------------------------------------


class _Transcript:
    def __init__(self, directory):
        self.directory = directory
        os.makedirs(directory, exist_ok=True)

    def append(self, name, line):
        path = os.path.join(self.directory, name)
        try:
            if os.path.getsize(path) + len(line) + 1 > ROTATE_BYTES:
                os.replace(path, path + ".1")
        except FileNotFoundError:
            pass
        with open(path, "ab") as handle:
            handle.write(line + b"\n")


# --- the client -------------------------------------------------------------


def _base_table():
    from cardo import operations
    return operations


_launch_credential = None


def _configure_launch(config):
    """Keep a child's credential in process, scoped to its launch socket."""
    global _launch_credential
    socket, credential = config.get("socket"), config.get("credential")
    _launch_credential = (os.path.normcase(os.path.abspath(socket)), credential) if socket and credential else None


def _valid_caller(value):
    return (isinstance(value, str) and 1 <= len(value) <= 128
            and all(c.isascii() and (c.isalnum() or c in "._:@/+-") for c in value))


def _labels(client, caller):
    """The attribution fields a request carries. The kernel logs a caller it
    cannot accept as `invalid`, so a bad one is refused here instead."""
    labels = {}
    if client is not None:
        if not (isinstance(client, str) and client):
            raise ValueError(f"client must be a non-empty string: {client!r}")
        labels["client"] = client
    if caller is not None:
        if not _valid_caller(caller):
            raise ValueError(f"caller must be 1 to 128 of A-Z a-z 0-9 . _ : @ / + -: {caller!r}")
        labels["caller"] = caller
    return labels


def _check_table(table):
    for code, cls in (getattr(table, "ERRORS", None) or {}).items():
        if not (isinstance(cls, type) and issubclass(cls, Refused)):
            raise TypeError(f"table ERRORS[{code!r}] is not a Refused subclass: {cls!r}")


class Client:
    """Calls over one transport. Built by connect(); see this file's docstring."""

    def __init__(self, opener, program=None, timeout=30.0, transcript=None, table=None,
                 client=None, caller=None):
        if table is not None:
            _check_table(table)
        self._labels = _labels(client, caller)
        self._credential = None
        if _launch_credential and isinstance(opener, _Opener):
            socket, credential = _launch_credential
            if os.path.normcase(os.path.abspath(opener.path)) == socket:
                self._credential = credential
        self._opener = opener
        self._waits = _Waits(program)
        self.timeout = timeout
        self._transcript = _Transcript(transcript) if transcript else None
        self._table = table
        self._transport = None
        self._next_id = 0
        self._dead = None
        self._served = 0

    # Transport lifecycle. A failure closes it; the next call opens a new one.

    def _open(self):
        # A connection the kernel closed while idle is replaced before
        # anything is sent on it; that is not a retry, since nothing was sent.
        if self._transport is not None and self._opener.reconnects and self._transport.hung_up():
            self._transport.close()
            self._transport = None
        if self._transport is None:
            if self._dead is not None:
                raise Disconnected(self._dead)
            self._transport = self._opener(self._waits)
        return self._transport

    def _fail(self, error):
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        if not self._opener.reconnects:
            self._dead = f"the client is closed: {error}"
        return error

    def close(self):
        """Close the connection. A connect() client opens a new one on its next call."""
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        if not self._opener.reconnects:
            self._dead = "the client is closed"

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # Lines.

    def _log(self, name, line):
        if self._transcript is not None:
            self._transcript.append(name, line)

    def _send(self, transport, request, deadline):
        line = json.dumps(request, separators=(",", ":")).encode()
        self._log("requests.ndjson", line)
        if self._credential is not None:
            line = json.dumps({**request, "credential": self._credential}, separators=(",", ":")).encode()
        transport.write_line(line + b"\n", deadline)

    def _receive(self, transport, deadline):
        return self._decode(transport.read_line(deadline))

    def _decode(self, line):
        self._log("responses.ndjson", line)
        try:
            value = json.loads(line)
        except ValueError:
            raise ProtocolViolation(f"not JSON: {line[:200]!r}") from None
        if not isinstance(value, dict):
            raise ProtocolViolation(f"not a JSON object: {line[:200]!r}")
        return value

    def _refused(self, error, request_id):
        if not isinstance(error, dict) or not isinstance(error.get("code"), str):
            raise ProtocolViolation(f"a refusal without a code: {error!r}")
        code, message = error["code"], error.get("message") or ""
        details = error.get("details") if isinstance(error.get("details"), dict) else {}
        for table in (self._table, _base_table()):
            cls = (getattr(table, "ERRORS", None) or {}).get(code) if table is not None else None
            if cls is not None:
                return cls(message, details, request_id=request_id)
        return Refused(message, details, request_id=request_id, code=code)

    def _request(self, transport, op, args, deadline):
        """Send one request; answers its id."""
        self._next_id += 1
        self._send(transport, {"id": self._next_id, "op": op, "args": args or {}, **self._labels}, deadline)
        return self._next_id

    def _exchange(self, transport, op, args, timeout):
        """One request and its reply, on `transport`. Answers the reply."""
        limit = self.timeout if timeout is None else timeout
        deadline = time.monotonic() + limit
        try:
            request_id = self._request(transport, op, args, deadline)
            reply = self._receive(transport, deadline)
        except _Expired:
            raise CallTimeout(f"{op}: no reply within {limit} s; its outcome is unknown") from None
        return self._answer(op, reply, request_id)

    def _answer(self, op, reply, request_id):
        if reply.get("id") != request_id:
            raise ProtocolViolation(f"{op}: reply id {reply.get('id')!r} is not {request_id!r}")
        if reply.get("ok") is True:
            return reply
        if reply.get("ok") is False:
            raise self._refused(reply.get("error"), request_id)
        raise ProtocolViolation(f"{op}: a reply without ok: {reply!r}"[:300])

    def _unlisted(self, op):
        """Gate only on a table that lists operations; one that only names
        error classes leaves every operation to the kernel."""
        if getattr(self._table, "OPERATIONS", None) is None:
            return False
        tables = (self._table, _base_table())
        return not any(op in (getattr(t, "OPERATIONS", None) or ()) for t in tables)

    def call(self, op, args=None, timeout=None):
        """Send one request and answer its `result`."""
        if self._unlisted(op):
            raise Refused(f"{op} is not in the client's operation table; nothing was sent",
                          {"operation": op}, code="unknown_operation")
        transport = self._open()
        try:
            return self._exchange(transport, op, args, timeout).get("result")
        except (CallTimeout, Disconnected, ProtocolViolation) as error:
            raise self._fail(error)
        except Refused:
            raise
        except BaseException:
            # Stopped (or anything else) mid-exchange leaves a reply unread;
            # the connection is no longer aligned, so it goes.
            self._fail(Disconnected("a call was interrupted"))
            raise

    def query(self, graph, type=None, where=None, fields=None, order=None, limit=None,
              timeout=None):
        """graph.query, following `after` to the last page. Answers
        Rows(rows, fence); a commit between pages refuses stale_page."""
        args = {"graph": graph}
        for key, value in (("type", type), ("where", where), ("fields", fields),
                           ("order", order), ("limit", limit)):
            if value is not None:
                args[key] = value
        rows, fence = [], None
        while True:
            result = self.call("graph.query", args, timeout)
            rows.extend(result.get("rows") or [])
            fence = result.get("fence")
            if not result.get("next"):
                return Rows(rows, fence)
            args = dict(args, after=result["next"])

    def open_watch(self, graph, type=None, where=None, fields=None):
        """A Watch for query.subscribe on a connection of its own. Opening
        sends nothing; the first wait() that includes it subscribes."""
        if not self._opener.reconnects:
            raise Disconnected("watch needs a connection of its own; this client has one")
        args = {"graph": graph}
        for key, value in (("type", type), ("where", where), ("fields", fields)):
            if value is not None:
                args[key] = value
        return Watch(self, args)

    def open_follow(self, source, filter=None, after=None):
        """A lazy ledger subscription, resuming from its durable cursor."""
        if source == "kernel":
            raise ValueError("kernel is not a ledger source; use open_watch for document state")
        if after is not None and not (
                isinstance(after, Mapping) and set(after) == {"incarnation", "seq"}
                and isinstance(after["incarnation"], str) and type(after["seq"]) is int):
            raise ValueError("after must be {incarnation: string, seq: integer}")
        if not self._opener.reconnects:
            raise Disconnected("follow needs a connection of its own; this client has one")
        args = {"source": source}
        if filter is not None:
            args["filter"] = filter
        return Follow(self, args, after)

    def follow(self, source, filter=None, after=None):
        """open_follow plus wait on that follow, yielding Event values."""
        return self._follow(self.open_follow(source, filter, after))

    def watch(self, graph, type=None, where=None, fields=None):
        """open_watch plus wait() on that one watch: yields Change values,
        a reset first, and a reset again after every re-subscribe."""
        return self._follow(self.open_watch(graph, type, where, fields))

    def _follow(self, stream):
        try:
            while True:
                yield self.wait([stream])[1]
        finally:
            stream.close()

    def wait(self, streams, timeout=None):
        """Answer (stream, value) for a Watch or Follow, or None on timeout.
        Closed streams are skipped. Of several with a value ready, the one
        served longest ago wins. With no open stream, a timeout sleeps; without
        one it raises ValueError, since it could never return."""
        deadline = None if timeout is None else time.monotonic() + timeout
        span = 0.0  # the first pass polls, so every connection's lines are in
        while True:
            self._waits.tick()
            live = sorted((w for w in streams if not w.closed), key=lambda w: w._served)
            if not live and deadline is None:
                # It would tick alive for ever, so no host would restart it.
                raise ValueError("wait has no open stream and no timeout; it would never return")
            readers = {w._transport.read_fd: w for w in live if w._transport is not None}
            if readers:
                try:
                    ready = select.select(list(readers), [], [], span)[0]
                except (OSError, ValueError):
                    ready = list(readers)  # each watch's read finds its own failure
                for fd in ready:
                    readers[fd]._read()
            elif span > 0:
                time.sleep(span)
            now = time.monotonic()
            for watch in live:
                change = watch._step(now)
                if change is not None:
                    self._served += 1
                    watch._served = self._served
                    return watch, change
            span = TICK if deadline is None else min(TICK, deadline - now)
            if span <= 0:
                return None
            for watch in live:
                if watch._due is not None:
                    span = min(span, max(0.0, watch._due - now))
            span = self._waits.span(span)


class _Stream:
    """Shared connection, reply deadline, backoff and nonblocking step loop."""

    def __init__(self, client, args):
        self._client, self._args = client, args
        self._transport = None
        self._request_id = None      # the subscribe awaiting its reply
        self._due = time.monotonic()  # when to (re)connect, or the reply's deadline
        self._backoff = BACKOFF_FIRST
        self._eof = False
        self._served = 0
        self.closed = False

    def close(self):
        """End this stream; a wait skips it from now on."""
        self.closed = True
        self._drop()
        self._due = None

    def _drop(self):
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        self._request_id = None
        self._eof = False

    def _lost(self, now):
        """A lag, a close, a lost connection or a subscribe that went
        unanswered: re-subscribe after this stream's backoff."""
        self._drop()
        self._due = now + self._backoff
        self._backoff = min(self._backoff * 2, BACKOFF_MAX)

    def _read(self):
        if not self._transport.fill():
            self._eof = True

    def _step(self, now):
        """Advance without blocking; answers a decoded value or None."""
        client = self._client
        if self._transport is None:
            if now < self._due:
                return None
            try:
                self._transport = client._opener(client._waits)
                op, args = self._subscribe()
                self._request_id = client._request(self._transport, op, args, now + client.timeout)
            except (Disconnected, _Expired):
                self._lost(now)
                return None
            except BaseException:
                self._drop()
                raise
            self._due = now + client.timeout
            return None
        while True:
            line = self._transport.take_line()
            if line is None:
                if self._eof or (self._request_id is not None and now >= self._due):
                    self._lost(now)
                return None
            try:
                value = client._decode(line)
                if self._request_id is not None:
                    reply = client._answer(self._subscribe()[0], value, self._request_id)
                    self._request_id, self._due = None, None
                    self._backoff = BACKOFF_FIRST
                    result = self._reply(reply.get("result") or {})
                else:
                    result = self._line(value, now)
                if result is not None:
                    return result
                if self._transport is None:
                    return None
            except Refused as error:
                self._lost(now)
                if not self._retry(error):
                    raise
                return None
            except BaseException:
                self._lost(now)
                raise

    def _retry(self, error):
        return False


class Watch(_Stream):
    """One query.subscribe; each new subscription yields a snapshot reset."""

    def _subscribe(self):
        return "query.subscribe", self._args

    def _reply(self, result):
        return _reset(result)

    def _line(self, value, now):
        if isinstance(value.get("diff"), dict):
            return _diff(value["diff"])
        if isinstance(value.get("event"), dict) and value["event"].get("kind") == "lag":
            self._lost(now)
            return None
        raise ProtocolViolation(f"not a subscription line: {value!r}"[:300])


class Follow(_Stream):
    """One durable ledger subscription. Only lag resets its cursor."""

    def __init__(self, client, args, after):
        super().__init__(client, args)
        self.cursor = dict(after) if after is not None else None
        self._lag = None

    def _subscribe(self):
        args = dict(self._args)
        if self.cursor is not None and self._lag is None:
            args.update(after=self.cursor["seq"], incarnation=self.cursor["incarnation"])
        return "events.subscribe", args

    def _cursor(self, value):
        cursor = {"incarnation": value.get("incarnation"), "seq": value.get("cursor")}
        if not isinstance(cursor["incarnation"], str) or type(cursor["seq"]) is not int:
            raise ProtocolViolation(f"not a ledger cursor: {value!r}"[:300])
        if self.cursor is not None and self._lag is None and (cursor["incarnation"] != self.cursor["incarnation"]
                                       or cursor["seq"] < self.cursor["seq"]):
            raise ProtocolViolation(f"ledger cursor moved backwards without lag: {cursor!r}")
        self.cursor = cursor
        return dict(cursor)

    def _reply(self, result):
        cursor = self._cursor(result)
        if self._lag is not None:
            details, self._lag = self._lag, None
            return Event("reset", self._args["source"], cursor, None, details)
        return None

    def _retry(self, error):
        if error.code == "lag":
            self._lag = error.details
            return True
        return error.code == "source_unavailable"

    def _line(self, value, now):
        event = value.get("event")
        if isinstance(event, dict) and event.get("source") == self._args["source"]:
            kind = event.get("kind")
            if kind == "lag":
                self._lag = dict(event)
                self._lost(now)
                return None
            if kind in ("ledger.row", "caught_up"):
                row = event.get("row") if kind == "ledger.row" else None
                if kind == "ledger.row" and (not isinstance(row, dict)
                                             or set(row) != {"kind", "identity", "payload"}):
                    raise ProtocolViolation(f"not a ledger row: {value!r}"[:300])
                return Event("row" if kind == "ledger.row" else kind, event["source"],
                             self._cursor(event), row, None)
        raise ProtocolViolation(f"not a subscription line: {value!r}"[:300])


class _Opener:
    def __init__(self, path):
        self.path = path
        self.reconnects = True

    def __call__(self, waits):
        return _socket_transport(self.path, waits)


class _Descriptors:
    """The one transport a descriptor client has; it never reconnects."""

    reconnects = False

    def __init__(self, read_fd, write_fd):
        self.read_fd, self.write_fd = read_fd, write_fd

    def __call__(self, waits):
        return _Transport(self.read_fd, self.write_fd, waits, lambda: None)


def over(read_fd, write_fd, program=None, timeout=30.0, transcript=None, table=None,
         client=None, caller=None):
    """A client over two descriptors the caller opened (a child's stdout and
    stdin). Both are made non-blocking. It never reconnects: a transport
    failure closes the client, and every later call raises Disconnected.
    The descriptors stay the caller's to close."""
    if os.name == "nt":
        raise Disconnected("unsupported_platform: wire.over requires Unix")
    for fd in (read_fd, write_fd):
        os.set_blocking(fd, False)
    opened = Client(_Descriptors(read_fd, write_fd), program, timeout, transcript, table, client, caller)
    opened._open()
    return opened


def connect(socket_path, program=None, timeout=30.0, transcript=None, table=None,
            client=None, caller=None):
    """A client of the kernel at `socket_path`. It connects now and, after a
    transport failure, again on the next call."""
    opened = Client(_Opener(socket_path), program, timeout, transcript, table, client, caller)
    opened._open()
    return opened
