"""The proof's extension provider `nvext`: a real worker process.

`nvext.stamp` reads its snapshot and proposes one node recording how many
records it saw. With `pause` it outlives the runtime's call timeout. The
idempotency class (`docs/cardo-wire-v3.md` §16) uses three more inputs: `marker`, a path the
worker writes as the call starts; `hold_ms`, how long it then holds the call;
and `tally`, which stamps a new node `<id>-<n>` on each landing.
"""

import json
import os
import time

from cardo import worker

RECORD_FAMILIES = ("metric", "ledger", "signal", "memo")


def inspect(args):
    snapshot = args["snapshot"]
    return {"fence": {"kind": "whole_document", **snapshot["fence"]},
            "generation": snapshot["generation"], "edits": [],
            "value": {"owner": "b", "arguments": args["arguments"]}}


def stamp(args):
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
    return {
        "fence": {"kind": "whole_document", **snapshot["fence"]},
        "generation": snapshot["generation"],
        "edits": [{"kind": "nonvisual.create", "id": node_id, "type": "nvext.stamp", "payload": {"count": count}}],
        "value": {"count": count},
    }


def wait(args):
    arguments = args["arguments"]
    if arguments.get("marker"):
        with open(arguments["marker"] + ".tmp", "w") as marker:
            json.dump({"caller": os.environ.get("PRAESIDIUM_CALLER")}, marker)
        os.replace(arguments["marker"] + ".tmp", arguments["marker"])
    time.sleep(arguments.get("hold_ms", 0) / 1000)
    return {"fence": {"kind": "whole_document", **args["snapshot"]["fence"]},
            "generation": args["snapshot"]["generation"], "edits": [], "value": {}}


worker.serve({
    "worker.runtime_info": lambda args: {},
    "worker.activate": lambda args: {"activated": []},
    "worker.deactivate": lambda args: {},
    "worker.shutdown": lambda args: {},
    "document.inspect": inspect,
    "nvext.stamp": stamp,
    "nvext.wait": wait,
})
