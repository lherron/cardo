"""The proof's ingest provider `nvingest` (ingest spec §12): a real worker.

The source is an append-only local file of JSON lines:
  {"op": "upsert", "key": K, "value": V[, "type": T]}
  {"op": "remove", "key": K[, "type": T]}
`type` defaults to `nvingest.fact`. Naming another type lets a grader
force an edit on an undeclared type.

The cursor is a byte offset just past the last line read. Bootstrap
(`cursor: null`) captures the file's end C0 first, folds every line before
it into the current facts, and lists them in key order. A listing split by
`limit` or the config's `page_size` returns `{"listing_after", "then": C0}`
and ends with C0 itself. A cursor it cannot read, or one past the end of the
file, answers `{"reset": true}`. Config `pause_ms` holds each call open, so
a burst of wakes lands while a run is in flight.
"""

import json
import os
import sys
import time

FACT = "nvingest.fact"


def size(path):
    try:
        return os.path.getsize(path)
    except FileNotFoundError:
        return 0


def read(path, start, end):
    if end <= start:
        return b""
    with open(path, "rb") as source:
        source.seek(start)
        return source.read(end - start)


def complete_end(path, start):
    """The offset just past the last complete line at or after `start`."""
    cut = read(path, start, size(path)).rfind(b"\n")
    return start + cut + 1 if cut >= 0 else start


def lines(data):
    return [json.loads(raw) for raw in data.split(b"\n") if raw.strip()]


def edit(line):
    kind = line.get("type", FACT)
    key = {"key": line["key"]}
    if line["op"] == "remove":
        return {"kind": "remove_by_key", "type": kind, "key": key}
    payload = {"key": line["key"]}
    if "value" in line:
        payload["value"] = line["value"]
    return {"kind": "upsert", "type": kind, "key": key, "payload": payload}


def listing(path, c0, after, page):
    facts = {}
    for line in lines(read(path, 0, c0)):
        if line["op"] == "upsert":
            facts[line["key"]] = line
        else:
            facts.pop(line["key"], None)
    keys = sorted(key for key in facts if after is None or key > after)
    chosen = keys[:page]
    edits = [edit(facts[key]) for key in chosen]
    if len(keys) > page:
        return {"cursor": {"listing_after": chosen[-1], "then": c0}, "edits": edits, "more": True}
    return {"cursor": c0, "edits": edits, "more": complete_end(path, c0) > c0}


def tail(path, offset, page):
    end = complete_end(path, offset)
    edits = []
    for raw in read(path, offset, end).split(b"\n"):
        if len(edits) == page:
            break
        offset += len(raw) + 1
        if raw.strip():
            edits.append(edit(json.loads(raw)))
    offset = min(offset, end)
    return {"cursor": offset, "edits": edits, "more": offset < end}


def ingest(args):
    cursor, config = args["cursor"], args["config"]
    path = config["path"]
    time.sleep(config.get("pause_ms", 0) / 1000)
    page = min(args["limit"], config.get("page_size", args["limit"]))
    if cursor is None:
        return listing(path, complete_end(path, 0), None, page)
    if isinstance(cursor, dict) and set(cursor) == {"listing_after", "then"}:
        if not isinstance(cursor["then"], int) or cursor["then"] > size(path):
            return {"reset": True}
        return listing(path, cursor["then"], cursor["listing_after"], page)
    if isinstance(cursor, int) and not isinstance(cursor, bool) and 0 <= cursor <= size(path):
        return tail(path, cursor, page)
    return {"reset": True}


for line in sys.stdin:
    request = json.loads(line)
    op = request["op"]
    try:
        if op == "worker.activate":
            result = {"activated": []}
        elif op == "nvingest.tail":
            result = ingest(request["args"])
        else:  # worker lifecycle calls the proof does not use
            result = {}
        answer = {"id": request["id"], "ok": True, "result": result}
    except Exception as error:  # the runtime records it and backs off
        answer = {"id": request["id"], "ok": False,
                  "error": {"code": "nvingest_failed", "message": str(error)}}
    sys.stdout.write(json.dumps(answer) + "\n")
    sys.stdout.flush()
