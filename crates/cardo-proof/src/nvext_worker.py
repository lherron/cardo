"""The proof's extension provider `nvext`: a real worker process.

`nvext.stamp` reads its snapshot and proposes one node recording how many
records it saw. With `pause` it outlives the runtime's call timeout.
"""

import json
import sys
import time

RECORD_FAMILIES = ("metric", "ledger", "signal", "memo")

for line in sys.stdin:
    request = json.loads(line)
    op = request["op"]
    args = request["args"]
    if op == "worker.activate":
        result = {"activated": []}
    elif op == "nvext.stamp":
        arguments = args["arguments"]
        snapshot = args["snapshot"]
        if arguments.get("pause"):
            time.sleep(5)
        count = sum(1 for node in snapshot["nodes"] if node["type"] in RECORD_FAMILIES)
        result = {
            "fence": {"kind": "whole_document", **snapshot["fence"]},
            "generation": snapshot["generation"],
            "edits": [
                {
                    "kind": "nonvisual.create",
                    "id": arguments["id"],
                    "type": "nvext.stamp",
                    "payload": {"count": count},
                }
            ],
            "value": {"count": count},
        }
    else:
        result = {}
    sys.stdout.write(json.dumps({"id": request["id"], "ok": True, "result": result}) + "\n")
    sys.stdout.flush()
