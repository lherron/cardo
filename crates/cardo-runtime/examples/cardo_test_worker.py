"""Tiny real process used by the runtime integration driver."""

import json
import os
import sys
import time


for line in sys.stdin:
    request = json.loads(line)
    op = request["op"]
    args = request["args"]
    if op == "demo.crash":
        os._exit(2)
    if op in ("demo.extension", "demo.cancel"):
        if args["arguments"].get("marker"):
            with open(args["arguments"]["marker"], "w", encoding="utf-8") as marker:
                marker.write("running")
        if args["arguments"].get("pause"):
            time.sleep(1.0)
        snapshot = args["snapshot"]
        result = {
            "fence": {"kind": "whole_document", **snapshot["fence"]},
            "generation": snapshot["generation"] - (1 if args["arguments"].get("stale") else 0),
            "edits": [],
            "value": {},
        }
    elif op == "validate":
        if args["node"]["payload"].get("marker"):
            with open(args["node"]["payload"]["marker"], "w", encoding="utf-8") as marker:
                marker.write("running")
        if args["node"]["payload"].get("pause"):
            time.sleep(1.0)
        result = {"valid": not args["node"]["payload"].get("reject", False)}
    elif op == "worker.activate":
        result = {"activated": []}
    else:
        result = {}
    sys.stdout.write(json.dumps({"id": request["id"], "ok": True, "result": result}) + "\n")
    sys.stdout.flush()
