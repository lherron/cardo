"""Tiny real process used by the runtime integration driver."""

import os
import time

from cardo import worker


def extension(args):
    if args["arguments"].get("marker"):
        with open(args["arguments"]["marker"], "w", encoding="utf-8") as marker:
            marker.write("running")
    if args["arguments"].get("pause"):
        time.sleep(1.0)
    snapshot = args["snapshot"]
    return {
        "fence": {"kind": "whole_document", **snapshot["fence"]},
        "generation": snapshot["generation"] - (1 if args["arguments"].get("stale") else 0),
        "edits": [],
        "value": {},
    }


def validate(args):
    if args["node"]["payload"].get("marker"):
        with open(args["node"]["payload"]["marker"], "w", encoding="utf-8") as marker:
            marker.write("running")
    if args["node"]["payload"].get("pause"):
        time.sleep(1.0)
    return {"valid": not args["node"]["payload"].get("reject", False)}


def crash(args):
    os._exit(2)


worker.serve({
    "worker.runtime_info": lambda args: {},
    "worker.activate": lambda args: {"activated": []},
    "worker.deactivate": lambda args: {},
    "worker.shutdown": lambda args: {},
    "demo.crash": crash,
    "demo.extension": extension,
    "demo.cancel": extension,
    "validate": validate,
})
