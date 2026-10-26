#!/usr/bin/env python3
"""A fake HRC API for the wire suite's hrc target (T-11427, F7): stdlib only.

hrc-kernel reads HRC through six GET routes and one side-effect-free POST,
and nothing else (hrc-domain api.rs READ_SET). The suite serves its own
hrc-kernel with --hrc-socket pointed here, so the classes can write rows: a
write changes this fake's sessions and runtimes and appends one HRC event per
touched session, the way HRC itself would, and the kernel's hrc.project
binding ingests it.

Nothing here is a hand-written wire shape. `record` reads the raw responses
of the seven routes taken from a live HRC and keeps, per route, its key
shapes and one verbatim template object; the fake builds every object it
serves from those templates, and `shape_errors` checks a response against
the recorded (or a fresh live) shape. A route or method it doesn't serve
answers a JSON error naming both, so read-set drift names its route.

    hrc_fake.py record RAW_DIR OUT_JSON

RAW_DIR holds page-head.json, page-tail.json, page-wrong-incarnation.json,
sessions.json, presentation-runtimes.json, latest-by-session.json,
bounded-stream.raw, seats-read.json, seats-read-empty.json, tail-turn.json,
tail-before.json, tail-complete.json, tail-context.json and
tail-wrong-incarnation.json, as `curl --unix-socket <hrc.sock>` saved them.
"""

import copy
import datetime
import http.client
import http.server
import json
import os
import socket
import socketserver
import sys
import threading
import time
import urllib.parse
import uuid

RECORDED = os.path.join(os.path.dirname(os.path.realpath(__file__)), "hrc_api_recorded.json")
ROUTES = ["/v1/events/page", "/v1/events/bounded-stream", "/v1/events/latest-by-session",
          "/v1/events/tail", "/v1/presentation/runtimes", "/v1/sessions"]
SEATS = "/v1/presentation/seats/read"  # the read set's one POST
# The nested objects whose keys are part of a route's shape.
NESTED = {"session": ["identity"], "runtime": ["identity", "tmux", "presentation", "contextReading"],
          "event": ["identity"]}


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# --- shapes ----------------------------------------------------------------------


def _keys(items):
    """{always, sometimes} over the dict items' keys."""
    items = [item for item in items if isinstance(item, dict)]
    if not items:
        return {"always": [], "sometimes": []}
    union = set().union(*map(set, items))
    always = set.intersection(*map(set, items))
    return {"always": sorted(always), "sometimes": sorted(union - always)}


def shape_of(kind, items):
    """The key shape of a list of `kind` objects and of their nested objects."""
    shape = {"keys": _keys(items)}
    for field in NESTED[kind]:
        shape[field] = _keys([item[field] for item in items if isinstance(item, dict) and isinstance(item.get(field), dict)])
    return shape


def shape_errors(kind, shape, items):
    """Each way `items` leave `shape`: a missing always-key or an unknown key,
    at the top or in a nested object."""
    errors = []
    for item in items:
        where = [("", item, shape["keys"])] + [(f"{field}.", item[field], shape[field]) for field in NESTED[kind]
                                               if isinstance(item.get(field), dict)]
        for prefix, obj, keys in where:
            missing = set(keys["always"]) - set(obj)
            unknown = set(obj) - set(keys["always"]) - set(keys["sometimes"])
            if missing:
                errors.append(f"{kind} {prefix}missing {sorted(missing)}")
            if unknown:
                errors.append(f"{kind} {prefix}unknown {sorted(unknown)}")
    return sorted(set(errors))


def route_shapes(get):
    """The shapes of the seven routes as `get(route, query[, body])` answers
    them, with hrc-kernel's own queries: {envelopes: {route: keys}, session,
    runtime, event}."""
    head = get("/v1/events/page", {"afterSeq": 0, "limit": 1})
    page = get("/v1/events/page", {"afterSeq": max(head["head"] - 50, 0), "limit": 50})
    wrong = get("/v1/events/page", {"afterSeq": 0, "limit": 1, "ledgerIncarnationId": "wiresuite-not-current"})
    since = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=24)).isoformat()
    sessions = get("/v1/sessions", {"updatedSince": since, "latestGeneration": "true"})
    runtimes = get("/v1/presentation/runtimes", {})
    latest = get("/v1/events/latest-by-session", {})
    stream = get("/v1/events/bounded-stream", {"follow": "true", "ledgerIncarnationId": head["ledgerIncarnationId"],
                                               "afterSeq": max(head["head"] - 2, 0)})
    seats = get(SEATS, {}, {"sessionRefs": sorted({f"{s['scopeRef']}/lane:{s['laneRef']}" for s in sessions[:20]}),
                            "runtimeIds": sorted({r["runtimeId"] for r in runtimes["runtimes"][:20]})})
    seat = {"hostSessionId": latest[0]["hostSessionId"], "generation": latest[0]["generation"], "limit": 10}
    turn = get("/v1/events/tail", dict(seat, category="turn"))
    before = get("/v1/events/tail", dict(seat, category="turn", ledgerIncarnationId=turn["ledgerIncarnationId"],
                                         beforeHrcSeq=min([e["hrcSeq"] for e in turn["events"]] or [1])))
    context = get("/v1/events/tail", seat)
    tail_wrong = get("/v1/events/tail", dict(seat, ledgerIncarnationId="wiresuite-not-current", beforeHrcSeq=1))
    return _shapes(page, wrong, sessions, runtimes, latest, stream, seats, [turn, before, context], tail_wrong)


def _shapes(page, wrong, sessions, runtimes, latest, stream, seats, tails, tail_wrong):
    """The route shapes from one read of each route, live or raw."""
    events = (page["rows"] + latest + [line["event"] for line in stream if line.get("type") == "event"]
              + seats["events"] + [e for tail in tails for e in tail["events"]])
    return {
        "envelopes": {"page": sorted(page), "runtimes": sorted(runtimes), "refusal": sorted(wrong),
                      "refusal.error": sorted(wrong.get("error", {})),
                      "stream.ready": sorted(next(line for line in stream if line.get("type") == "ready")),
                      "stream.event": sorted(next((line for line in stream if line.get("type") == "event"), {})),
                      "seats": sorted(seats), "tail": sorted(set().union(*map(set, tails))),
                      "tail.refusal": sorted(tail_wrong), "tail.refusal.error": sorted(tail_wrong.get("error", {}))},
        "session": shape_of("session", sessions + seats["sessions"]),
        "runtime": shape_of("runtime", runtimes["runtimes"] + seats["runtimes"]),
        "event": shape_of("event", events),
    }


def compare_shapes(expected, actual):
    """Where `actual` (the fake's shapes) leaves `expected` (HRC's): envelope
    keys must be equal; every object key must be one HRC serves, and every
    key HRC always serves must be there."""
    errors = []
    for name, keys in expected["envelopes"].items():
        if name == "stream.event" and not actual["envelopes"].get(name):
            continue  # the fake had no event after the cursor
        if actual["envelopes"].get(name) != keys:
            errors.append(f"envelope {name}: HRC {keys}, fake {actual['envelopes'].get(name)}")
    for kind in NESTED:
        for part in ["keys"] + NESTED[kind]:
            want, got = expected[kind][part], actual[kind][part]
            allowed = set(want["always"]) | set(want["sometimes"])
            served = set(got["always"]) | set(got["sometimes"])
            if served - allowed:
                errors.append(f"{kind} {part}: the fake serves keys HRC never does: {sorted(served - allowed)}")
            if served and set(want["always"]) - set(got["always"]):
                errors.append(f"{kind} {part}: the fake omits keys HRC always serves: "
                              f"{sorted(set(want['always']) - set(got['always']))}")
    return errors


# --- a client for a unix-socket HTTP server ---------------------------------------


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=15):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def getter(socket_path, stream_seconds=3):
    """get(route, query[, body]) against an HRC API on `socket_path`: the
    JSON body, an error body as-is, or a bounded stream's lines read for a
    few seconds. A body is POSTed as JSON."""
    def get(route, query, body=None):
        connection = _UnixConnection(socket_path)
        try:
            if body is None:
                connection.request("GET", f"{route}?{urllib.parse.urlencode(query)}")
            else:
                connection.request("POST", route, json.dumps(body), {"Content-Type": "application/json"})
            response = connection.getresponse()
            if route != "/v1/events/bounded-stream":
                return json.loads(response.read())
            lines, deadline = [], time.time() + stream_seconds
            connection.sock.settimeout(0.5)
            buffer = b""
            while time.time() < deadline:
                try:
                    chunk = response.read1(65536)
                except (socket.timeout, TimeoutError):
                    if lines:
                        break
                    continue
                if not chunk:
                    break
                buffer += chunk
                *done, buffer = buffer.split(b"\n")
                lines += [json.loads(line) for line in done if line.strip()]
            return lines
        finally:
            connection.close()
    return get


# --- record ------------------------------------------------------------------------


def record(raw_dir, out):
    """The recorded shapes and templates from a live HRC's raw responses."""
    def load(name):
        with open(os.path.join(raw_dir, name)) as handle:
            return json.load(handle)
    head, page, wrong = load("page-head.json"), load("page-tail.json"), load("page-wrong-incarnation.json")
    sessions, runtimes, latest = load("sessions.json"), load("presentation-runtimes.json"), load("latest-by-session.json")
    with open(os.path.join(raw_dir, "bounded-stream.raw")) as handle:
        stream = [json.loads(line) for line in handle.read().splitlines() if line.startswith("{")]
    seats, seats_empty = load("seats-read.json"), load("seats-read-empty.json")
    tails = [load(f"tail-{name}.json") for name in ("turn", "before", "complete", "context")]
    tail_wrong = load("tail-wrong-incarnation.json")
    shapes = _shapes(page, wrong, sessions, runtimes, latest, stream, seats, tails, tail_wrong)
    # Templates: one verbatim object each. The session with only the keys HRC
    # always serves (no launch intent or continuation to carry along), the
    # runtime with every optional part, and the smallest runtime event.
    session = min(sessions, key=lambda s: (len(s), len(json.dumps(s))))
    runtime = max((r for r in runtimes["runtimes"] if {"tmux", "presentation", "contextReading"} <= set(r)),
                  key=lambda r: -len(json.dumps(r)))
    event = min((e for e in page["rows"] if e.get("runtimeId") and "evidenceOrigin" not in e),
                key=lambda e: len(json.dumps(e)))
    recorded = {
        "recorded_at": stream_time(stream) or now(),
        "source": "live HRC API, read-only GETs (T-11427); seats/read and tail (T-11836)",
        "head": {"ledgerIncarnationId": head["ledgerIncarnationId"], "head": head["head"]},
        "shapes": shapes,
        "templates": {"session": session, "runtime": runtime, "event": event, "refusal": wrong,
                      "ready": next(line for line in stream if line.get("type") == "ready"),
                      "seats": seats_empty, "tail": dict(tails[2], events=[])},
    }
    with open(out, "w") as handle:
        json.dump(recorded, handle, indent=1, sort_keys=True)
        handle.write("\n")
    return recorded


def stream_time(stream):
    return next((line["event"]["ts"] for line in stream if line.get("type") == "event"), None)


def recorded():
    with open(RECORDED) as handle:
        return json.load(handle)


# --- the fake ----------------------------------------------------------------------


class _Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


class FakeHrc:
    """HRC's read side over a unix socket, writable by the suite. Every
    object is a recorded template with the fields a seat needs replaced."""

    # A bounded stream ends before hrc-kernel's 30 s request timeout; the
    # kernel reconnects, as it does to HRC.
    STREAM_SECONDS = 20

    def __init__(self, socket_path):
        self.path = socket_path
        self.templates = recorded()["templates"]
        self.incarnation = uuid.uuid4().hex
        self.lock = threading.Condition()
        self.events = []
        self.sessions = {}  # scopeRef -> session
        self.runtimes = {}  # runtimeId -> runtime
        self.server = None

    # -- the suite's side

    def head(self):
        with self.lock:
            return self.events[-1]["hrcSeq"] if self.events else 0

    def clear(self):
        """A fresh seat model (the ledger keeps its incarnation and seqs)."""
        with self.lock:
            self.sessions.clear()
            self.runtimes.clear()

    @staticmethod
    def identity(scope):
        parts = scope.split(":")
        return {"kind": "project-task", "agentId": parts[1], "projectId": parts[3], "taskId": parts[5]}

    def put_session(self, scope, generation=1, status="active"):
        with self.lock:
            session = copy.deepcopy(self.templates["session"])
            at = now()
            session.update(hostSessionId=f"hsid-{uuid.uuid5(uuid.NAMESPACE_URL, f'{scope}/{generation}')}",
                           scopeRef=scope, laneRef="main", generation=generation, status=status,
                           identity=self.identity(scope), createdAt=self.sessions.get(scope, {}).get("createdAt", at),
                           updatedAt=at)
            self.sessions[scope] = session
            return session

    def put_runtime(self, scope, runtime_id, context=None, tmux=None, status="ready"):
        """A runtime on `scope`'s current session; `context` and `tmux` are
        HRC's contextReading and tmux objects, absent when None."""
        with self.lock:
            session = self.sessions[scope]
            runtime = copy.deepcopy(self.templates["runtime"])
            runtime.update(runtimeId=runtime_id, hostSessionId=session["hostSessionId"], scopeRef=scope,
                           laneRef=session["laneRef"], generation=session["generation"], status=status,
                           identity=self.identity(scope))
            for field, value in (("contextReading", context), ("tmux", tmux)):
                if value is None:
                    runtime.pop(field, None)
                else:
                    runtime[field] = value
            self.runtimes[runtime_id] = runtime
            return runtime

    def remove(self, scope):
        """The session on `scope` and its runtimes are gone from HRC."""
        with self.lock:
            self.sessions.pop(scope, None)
            for runtime_id in [r for r, runtime in self.runtimes.items() if runtime["scopeRef"] == scope]:
                del self.runtimes[runtime_id]

    def append(self, scope, runtime_id=None, session=None):
        """One HRC event on `scope` (naming `runtime_id` when given); answers
        its hrcSeq."""
        with self.lock:
            session = session or self.sessions.get(scope) or {}
            event = copy.deepcopy(self.templates["event"])
            seq = (self.events[-1]["hrcSeq"] if self.events else 0) + 1
            event.update(hrcSeq=seq, streamSeq=seq, ts=now(), scopeRef=scope, laneRef="main",
                         hostSessionId=session.get("hostSessionId", ""), generation=session.get("generation", 1),
                         identity=self.identity(scope))
            if runtime_id:
                event["runtimeId"] = runtime_id
            else:
                event.pop("runtimeId", None)
            for field in ("runId", "transport"):
                if field in event and not runtime_id:
                    event.pop(field)
            self.events.append(event)
            self.lock.notify_all()
            return seq

    # -- HRC's side

    def refusal(self, code, message, detail):
        refusal = copy.deepcopy(self.templates["refusal"])
        refusal["error"].update(code=code, message=message, detail=detail)
        return refusal

    def fenced(self, query):
        """HRC's cursor_invalid refusal when the query names another ledger
        incarnation; None when it names none or this one."""
        expected = query.get("ledgerIncarnationId")
        if expected and expected != self.incarnation:
            refusal = copy.deepcopy(self.templates["refusal"])  # HRC's own cursor_invalid
            refusal["error"]["detail"] = {"expectedLedgerIncarnationId": expected,
                                          "currentLedgerIncarnationId": self.incarnation}
            return 409, refusal
        return None

    def page(self, query):
        fenced = self.fenced(query)
        if fenced:
            return fenced
        after, limit = int(query.get("afterSeq", 0)), int(query.get("limit", 100))
        with self.lock:
            head = self.events[-1]["hrcSeq"] if self.events else 0
            rows = [e for e in self.events if e["hrcSeq"] > after][:limit]
        scanned = rows[-1]["hrcSeq"] if len(rows) == limit else head
        return 200, {"ledgerIncarnationId": self.incarnation, "head": head, "rows": copy.deepcopy(rows),
                     "scannedThrough": max(scanned, min(after, head))}

    def sessions_list(self, query):
        with self.lock:
            sessions = list(self.sessions.values())
        if "updatedSince" in query:
            since = query["updatedSince"]
            sessions = [s for s in sessions if _instant(s["updatedAt"]) >= _instant(since)]
        if "scopeRef" in query:
            sessions = [s for s in sessions if s["scopeRef"] == query["scopeRef"]
                        and s["laneRef"] == query.get("laneRef", "main")]
        return 200, copy.deepcopy(sessions)

    def latest(self, _query):
        with self.lock:
            latest = {}
            for event in self.events:
                latest[event["hostSessionId"]] = event
            return 200, copy.deepcopy(sorted(latest.values(), key=lambda e: -e["hrcSeq"]))

    def runtimes_list(self, _query):
        with self.lock:
            return 200, {"ok": True, "runtimes": copy.deepcopy(list(self.runtimes.values()))}

    def tail(self, query):
        """The newest `limit` events matching the query's session, generation
        and category, before beforeHrcSeq, ascending; `truncated` when older
        matching events remain."""
        fenced = self.fenced(query)
        if fenced:
            return fenced
        limit, before = int(query["limit"]), int(query.get("beforeHrcSeq", 0)) or None
        with self.lock:
            matching = [e for e in self.events
                        if all(str(e.get(field)) == query[field] for field in ("hostSessionId", "generation", "category")
                               if field in query) and (before is None or e["hrcSeq"] < before)]
            tail = copy.deepcopy(self.templates["tail"])
            tail.update(events=copy.deepcopy(matching[-limit:]), ledgerIncarnationId=self.incarnation,
                        headHrcSeq=self.events[-1]["hrcSeq"] if self.events else 0, truncated=len(matching) > limit)
            return 200, tail

    def seats_read(self, body):
        """HRC's keyed seat read: for each sessionRef, and each named
        runtime's seat, the seat's session, its runtimes and the session's
        latest event."""
        refs, runtime_ids = (body or {}).get("sessionRefs"), (body or {}).get("runtimeIds")
        if not (isinstance(refs, list) and isinstance(runtime_ids, list)
                and all(isinstance(k, str) and k for k in refs + runtime_ids)):
            return 400, self.refusal("malformed_request", "sessionRefs and runtimeIds must be arrays of nonempty strings",
                                     {})
        with self.lock:
            keys = {tuple(ref.split("/lane:", 1)) for ref in refs}
            keys |= {(self.runtimes[r]["scopeRef"], self.runtimes[r]["laneRef"]) for r in runtime_ids if r in self.runtimes}
            seats = copy.deepcopy(self.templates["seats"])
            for scope, lane in sorted(keys):
                session = self.sessions.get(scope)
                if session and session["laneRef"] == lane:
                    seats["sessions"].append(session)
                    seats["events"] += [e for e in self.events if e["hostSessionId"] == session["hostSessionId"]
                                        and e["generation"] == session["generation"]][-1:]
                seats["runtimes"] += [r for r in self.runtimes.values() if (r["scopeRef"], r["laneRef"]) == (scope, lane)]
            return 200, copy.deepcopy(seats)

    def unserved(self, method, route):
        """A route or method outside what the fake serves: a JSON error that
        names both, so a read-set change says which route it needs."""
        served = route in ROUTES + [SEATS]
        return (405 if served else 404), self.refusal(
            "hrc_fake_unserved", f"the fake HRC API does not serve {method} {route}", {"method": method, "route": route})

    def stream(self, query, write):
        """bounded-stream: the ready line, then each event after afterSeq as
        it lands, until STREAM_SECONDS pass or the reader leaves."""
        if query.get("ledgerIncarnationId", self.incarnation) != self.incarnation:
            return False
        after = int(query.get("afterSeq", 0))
        ready = copy.deepcopy(self.templates["ready"])
        ready.update(ledgerIncarnationId=self.incarnation, acceptedAfterHrcSeq=after, replayHeadHrcSeq=self.head())
        write(ready)
        deadline = time.time() + self.STREAM_SECONDS
        while time.time() < deadline:
            with self.lock:
                fresh = [e for e in self.events if e["hrcSeq"] > after]
                if not fresh:
                    self.lock.wait(min(1.0, max(deadline - time.time(), 0)))
                    continue
            for event in fresh:
                write({"type": "event", "ledgerIncarnationId": self.incarnation, "event": event})
                after = event["hrcSeq"]
        return True

    def start(self):
        fake = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def address_string(self):
                return "unix"

            def answer(self, status, body):
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def __getattr__(self, name):
                # Every method but GET and POST: BaseHTTPRequestHandler's
                # 501 page would name neither the method nor the route.
                if name.startswith("do_"):
                    return lambda: self.answer(*fake.unserved(self.command, urllib.parse.urlsplit(self.path).path))
                raise AttributeError(name)

            def do_POST(self):
                route = urllib.parse.urlsplit(self.path).path
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if route != SEATS:
                    self.answer(*fake.unserved("POST", route))
                    return
                try:
                    body = json.loads(body)
                except ValueError:
                    body = None
                self.answer(*fake.seats_read(body))

            def do_GET(self):
                url = urllib.parse.urlsplit(self.path)
                query = dict(urllib.parse.parse_qsl(url.query))
                routes = {"/v1/events/page": fake.page, "/v1/sessions": fake.sessions_list,
                          "/v1/events/latest-by-session": fake.latest, "/v1/events/tail": fake.tail,
                          "/v1/presentation/runtimes": fake.runtimes_list}
                if url.path in routes:
                    self.answer(*routes[url.path](query))
                elif url.path == "/v1/events/bounded-stream":
                    self.send_response(200)
                    self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.end_headers()

                    def write(line):
                        data = (json.dumps(line) + "\n").encode()
                        self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                        self.wfile.flush()
                    try:
                        fake.stream(query, write)
                        self.wfile.write(b"0\r\n\r\n")
                    except OSError:
                        pass
                    self.close_connection = True
                else:
                    self.answer(*fake.unserved("GET", url.path))

        if os.path.exists(self.path):
            os.unlink(self.path)
        self.server = _Server(self.path, Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.server = None
        with self.lock:
            self.lock.notify_all()


def _instant(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))


def main():
    if len(sys.argv) != 4 or sys.argv[1] != "record":
        print(__doc__, file=sys.stderr)
        return 2
    result = record(sys.argv[2], sys.argv[3])
    print(json.dumps({kind: result["shapes"][kind]["keys"] for kind in NESTED}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
