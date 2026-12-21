"""Read-only checks of a live kernel that hold for any protocol 3 kernel.

    wire_suite.py --target live --socket PATH --workdir DIR [--class NAME]

No scratch host or fixture is started and nothing is written: the checks
read discovery and status and send one unknown operation, which every kernel
refuses. A product grades its own kernel's types, ingest and resources from
its own repository; the served reference hosts (`--target cardo`,
`--target cardo-ui`) carry the controlled mutation, restart and break
classes these reads cannot prove.
"""

import json
import os

import harness
from attribution import identify
from harness import Red, check


class Wire(harness.Wire):
    attribution = identify("cardo-wire-suite", "cardo-wire-suite")


def check_v3_refusal(response, code, claim):
    check(set(response) == {"id", "ok", "error", "generation"} and response["ok"] is False
          and type(response["generation"]) is int, claim, response)
    error = response["error"]
    check(error.get("code") == code and isinstance(error.get("message"), str) and error["message"],
          f"{claim}: the refusal names {code} and says why", error)
    violations = error.get("details", {}).get("violations")
    check(isinstance(violations, list) and violations
          and all(isinstance(v.get("fix"), str) and v["fix"] for v in violations),
          f"{claim}: each violation carries a fix", error)


def grade(args):
    """Grade the kernel at args.socket with reads and one unknown operation."""
    path = args.socket
    evidence = {"socket": path, "checks": {}}
    discovered = None

    def call(op, values=None):
        w = Wire(path)
        try:
            return w.call(op, values)
        finally:
            w.file.close()
            w.sock.close()

    def ok(op, values=None):
        response = call(op, values)
        check(response.get("ok") is True, f"{op} answers", response)
        return response["result"]

    def names(key):
        rows = discovered.get(key)
        check(isinstance(rows, list), f"discovery lists {key}", type(rows).__name__)
        listed = [row.get("name") for row in rows]
        check(all(isinstance(name, str) and name for name in listed), f"every {key} entry is named")
        check(len(set(listed)) == len(listed), f"{key} names are unique",
              sorted({n for n in listed if listed.count(n) > 1}))
        return listed

    def discovery():
        types = names("node_types")
        ops = names("operations")
        check("registry.discover" in ops, "registry.discover is itself declared", sorted(ops)[:20])
        codes = [e.get("code") for e in discovered.get("errors", [])]
        check(codes and all(isinstance(c, str) and c for c in codes), "discovery declares its refusal codes")
        check("unknown_operation" in codes, "unknown_operation is a declared refusal")
        kinds = discovered.get("fence_kinds")
        check(isinstance(kinds, list) and "whole_graph" in kinds, "the whole-graph fence kind is declared", kinds)
        return {"protocol": discovered["protocol"], "types": len(types), "operations": len(ops),
                "errors": len(codes), "fence_kinds": kinds}

    def unknown_operation():
        response = call("conformance.no_such_operation", {})
        check_v3_refusal(response, "unknown_operation", "an undeclared operation refuses")
        return response

    def status():
        if "kernel.status" not in names("operations"):
            return {"skipped": "kernel.status is not declared"}
        result = ok("kernel.status", {})
        check(isinstance(result, dict), "kernel.status answers an object", result)
        return {"keys": sorted(result)}

    checks = [("discovery", discovery), ("unknown_operation", unknown_operation), ("status", status)]
    unknown = set(args.only or []) - {name for name, _ in checks}
    check(not unknown, "requested live check exists", sorted(unknown))
    red = ran = 0
    try:
        for name, fn in checks:
            if args.only and name not in args.only:
                continue
            ran += 1
            try:
                if discovered is None:
                    catalog = ok("registry.discover")
                    protocol = catalog.get("protocol")
                    check(isinstance(protocol, dict) and protocol.get("major") == 3,
                          "discovery reports protocol 3", protocol)
                    discovered = catalog
                evidence["checks"][name] = {"ok": True, "result": fn()}
                print(f"GREEN live {name}", flush=True)
            except (Red, OSError, KeyError, ValueError) as exc:
                red += 1
                evidence["checks"][name] = {"ok": False, "error": str(exc)}
                print(f"RED   live {name}: {exc}", flush=True)
    finally:
        with open(os.path.join(args.workdir, "live.json"), "w") as stream:
            json.dump(evidence, stream, indent=2)
            stream.write("\n")
    print(f"live: {ran - red}/{ran} green", flush=True)
    return int(bool(red))
