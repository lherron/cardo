"""The request and response worker loop that WorkerRuntime drives
(docs/cardo-programs-v1.md §4.3), ported from arris's arris_worker.

    from cardo import worker
    worker.serve({"worker.activate": lambda args: {"activated": []}, ...})

One JSON object per line, both directions:

    -> {"id": "w1", "op": "...", "args": {...}}
    <- {"id": "w1", "ok": true,  "result": {...}}
    <- {"id": "w1", "ok": false, "error": {"code", "message", "details"}}

serve() first takes the protocol channel: it duplicates fd 1 for replies and
points fd 1 at stderr, so a print() or a C-level write lands in the log and
never shifts a reply. A malformed line answers `malformed_request` and an
unknown operation `unknown_operation`; neither ends the loop.

A handler that raises answers an error object built by `to_error(exc)`. The
default, `error_object`, is the shape cardo-execution's `map_backend_error`
reads: `code`, `message`, `details`, plus `python_type` and `traceback` (its
last 4096 characters). A cardo.wire.Refused keeps its code and details; any
other exception is `worker_failed`. A result that is not strict JSON (NaN,
infinity, an unserialisable value) is an `InvalidResult`, which the default
answers as `extension_contract_violation`, the code the host maps to its
contract violation. A product passes its own `to_error` to keep its own
codes. The loop ends at stdin EOF or when the reply pipe breaks.
"""

import json
import os
import signal
import sys
import traceback

__all__ = ["serve", "error_object", "InvalidResult"]


class InvalidResult(Exception):
    """A handler's result is not strict JSON."""

_CHANNEL = []


def _leads_group():
    return os.name == "nt" or os.getpgrp() == os.getpid()


def _exit_group(status=0):
    if os.name != "nt" and _leads_group():
        os.killpg(os.getpid(), signal.SIGKILL)
    os._exit(status)


def _request_lines(interrupt_on_eof=False):
    if not interrupt_on_eof and not _leads_group():
        return sys.stdin

    import queue
    import threading
    requests = queue.Queue()

    def read_requests():
        for line in sys.stdin:
            requests.put(line)
        # A callback can be blocked when the host dies.
        _exit_group()

    threading.Thread(target=read_requests, daemon=True).start()
    return iter(requests.get, None)


def _take_channel():
    if not _CHANNEL:
        for stream in (sys.stdin, sys.stdout):
            stream.reconfigure(encoding="utf-8", newline="\n")
        sys.stdout.flush()
        fd = os.dup(1)
        os.dup2(2, 1)
        _CHANNEL.append((fd, os.fdopen(fd, "w", encoding="utf-8", newline="\n", buffering=1)))
        sys.stdout = sys.stderr
    return _CHANNEL[0]


def _error(request_id, code, message, details=None):
    return {"id": request_id, "ok": False,
            "error": {"code": code, "message": message, "details": details or {}}}


def _strict(payload, *, default=None):
    return json.dumps(payload, allow_nan=False, separators=(",", ":"), default=default)


def error_object(exc):
    """The default error object for an exception a handler raised."""
    from cardo.wire import Refused
    if isinstance(exc, InvalidResult):
        code, message, details = "extension_contract_violation", str(exc), {}
    elif isinstance(exc, Refused) and isinstance(exc.code, str):
        code, message = exc.code, exc.message
        details = exc.details if isinstance(exc.details, dict) else {}
    else:
        code, message, details = "worker_failed", f"{type(exc).__name__}: {exc}", {"type": type(exc).__name__}
    formatted = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-4096:]
    return {"code": code, "message": message, "details": details,
            "python_type": type(exc).__name__, "traceback": formatted}


def _failed(request_id, exc, to_error):
    """The reply for `exc`. A `to_error` that itself fails, or answers what
    is not strict JSON, falls back to the default so a reply always goes."""
    for build in (to_error, error_object):
        try:
            reply = {"id": request_id, "ok": False, "error": build(exc)}
            return _strict(reply)
        except Exception:  # noqa: BLE001 - fall back to the default
            continue
    return _strict(_error(request_id, "worker_failed", "the error could not be reported"))


def _send(channel, text):
    fd, stream = channel
    try:
        stream.write(text + "\n")
        stream.flush()
    except BrokenPipeError:
        if _leads_group():
            _exit_group()
        # The host stopped reading; nobody can read this reply. Point the
        # descriptor at /dev/null so finalisation cannot raise, and exit.
        os.dup2(os.open(os.devnull, os.O_WRONLY), fd)
        raise SystemExit(0) from None


def _write(channel, payload):
    _send(channel, _strict(payload))


def serve(operations, to_error=None):
    """Answer requests from stdin with `operations` (name -> function of the
    request's args) until stdin closes. `to_error(exc)` builds the error
    object for a handler that raised; the default is `error_object`."""
    channel = _take_channel()
    for line in _request_lines():
        text = reply(line, operations, to_error)
        if text is not None:
            _send(channel, text)
    return 0


def reply(line, operations, to_error=None):
    """Parse one request, run its handler, and build the strict JSON reply.
    Channel ownership and process exit belong to the caller."""
    to_error = to_error or error_object
    line = line.strip()
    if not line:
        return None
    try:
        request = json.loads(line)
        if not isinstance(request, dict):
            raise ValueError("request must be a JSON object")
    except ValueError as exc:
        return _strict(_error(None, "malformed_request", str(exc), {"bytes": len(line)}))
    request_id = request.get("id")
    name = request.get("op")
    handler = operations.get(name) if isinstance(name, str) else None
    if handler is None:
        return _strict(_error(request_id, "unknown_operation", f"unknown worker operation {name!r}",
                              {"known": sorted(operations)}))
    try:
        result = handler(request.get("args") or {})
        try:
            text = _strict({"id": request_id, "ok": True, "result": result})
        except (TypeError, ValueError) as exc:
            raise InvalidResult(f"the result is not strict JSON: {exc}") from exc
    except Exception as exc:  # noqa: BLE001 - the reply carries it
        text = _failed(request_id, exc, to_error)
    return text
