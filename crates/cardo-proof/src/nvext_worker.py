"""The proof's extension provider `nvext`: a real worker process.

`nvext.stamp` reads its snapshot and proposes one node recording how many
records it saw. With `pause` it outlives the runtime's call timeout. The
idempotency class (wire v2 §10) uses three more inputs: `marker`, a path the
worker writes as the call starts; `hold_ms`, how long it then holds the call;
and `tally`, which stamps a new node `<id>-<n>` on each landing.
"""

import json
import os
import sys
import time

RECORD_FAMILIES = ("metric", "ledger", "signal", "memo")

for line in sys.stdin:
    request = json.loads(line)
    op = request["op"]
    args = request["args"]
    if op == "worker.activate":
        result = {"activated": []}
    elif op == "document.inspect":
        snapshot = args["snapshot"]
        result = {"fence": {"kind": "whole_document", **snapshot["fence"]},
                  "generation": snapshot["generation"], "edits": [],
                  "value": {"owner": "b", "arguments": args["arguments"]}}
    elif op == "nvext.stamp":
        arguments = args["arguments"]
        snapshot = args["snapshot"]
        if arguments.get("marker"):
            with open(arguments["marker"] + ".tmp", "w") as marker:
                json.dump({"caller": os.environ.get("PRAESIDIUM_CALLER")}, marker)
            os.replace(arguments["marker"] + ".tmp", arguments["marker"])
        if arguments.get("pause"):
            time.sleep(5)
        time.sleep(arguments.get("hold_ms", 0) / 1000)
        count = sum(1 for node in snapshot["nodes"] if node["type"] in RECORD_FAMILIES)
        node_id = arguments["id"]
        if arguments.get("tally"):
            landed = sum(1 for node in snapshot["nodes"] if node["id"].startswith(node_id + "-"))
            node_id = f"{node_id}-{landed + 1}"
        result = {
            "fence": {"kind": "whole_document", **snapshot["fence"]},
            "generation": snapshot["generation"],
            "edits": [
                {
                    "kind": "nonvisual.create",
                    "id": node_id,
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
