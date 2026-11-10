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
unknown operation `unknown_operation`; neither ends the loop. A handler that
raises a cardo.wire.Refused answers its code, message and details; any other
exception answers `worker_failed`. A result that is not strict JSON (NaN,
infinity, an unserialisable value) answers `invalid_result` rather than an
unparseable line. The loop ends at stdin EOF or when the reply pipe breaks.
"""

import json
import os
import sys

__all__ = ["serve"]

_CHANNEL = []


def _take_channel():
    if not _CHANNEL:
        sys.stdout.flush()
        fd = os.dup(1)
        os.dup2(2, 1)
        _CHANNEL.append((fd, os.fdopen(fd, "w", encoding="utf-8", buffering=1)))
        sys.stdout = sys.stderr
    return _CHANNEL[0]


def _error(request_id, code, message, details=None):
    return {"id": request_id, "ok": False,
            "error": {"code": code, "message": message, "details": details or {}}}


def _strict(payload):
    return json.dumps(payload, allow_nan=False, separators=(",", ":"))


def _write(channel, payload):
    fd, stream = channel
    try:
        text = _strict(payload)
    except (TypeError, ValueError) as exc:
        text = _strict(_error(payload.get("id"), "invalid_result",
                              f"the result is not strict JSON: {exc}", {"op_ok": payload.get("ok")}))
    try:
        stream.write(text + "\n")
        stream.flush()
    except BrokenPipeError:
        # The host stopped reading; nobody can read this reply. Point the
        # descriptor at /dev/null so finalisation cannot raise, and exit.
        os.dup2(os.open(os.devnull, os.O_WRONLY), fd)
        raise SystemExit(0) from None


def _failure(request_id, exc):
    from cardo.wire import Refused
    if isinstance(exc, Refused) and isinstance(exc.code, str):
        details = exc.details if isinstance(exc.details, dict) else {}
        return _error(request_id, exc.code, exc.message, details)
    return _error(request_id, "worker_failed", f"{type(exc).__name__}: {exc}", {"type": type(exc).__name__})


def serve(operations):
    """Answer requests from stdin with `operations` (name -> function of the
    request's args) until stdin closes."""
    channel = _take_channel()
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
            if not isinstance(request, dict):
                raise ValueError("request must be a JSON object")
        except ValueError as exc:
            _write(channel, _error(None, "malformed_request", str(exc), {"bytes": len(line)}))
            continue
        request_id = request.get("id")
        name = request.get("op")
        handler = operations.get(name) if isinstance(name, str) else None
        if handler is None:
            _write(channel, _error(request_id, "unknown_operation", f"unknown worker operation {name!r}",
                                   {"known": sorted(operations)}))
            continue
        try:
            result = handler(request.get("args") or {})
        except Exception as exc:  # noqa: BLE001 - the reply carries it
            _write(channel, _failure(request_id, exc))
            continue
        _write(channel, {"id": request_id, "ok": True, "result": result})
    return 0
