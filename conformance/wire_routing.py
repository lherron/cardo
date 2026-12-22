import contextlib
import json
import os
import re
import tempfile
import time

from harness import check
from harness import wait_for
from wire_fixture import Run
from wire_profiles import CardoProfile
from wire_read import _receipts
from wire_transport import ATTRIBUTION, Stream, V, Wire, reference_binary


# --- owner routing (`docs/cardo-wire-v3.md` §2) ---------------------------------------------------


def routing(run):
    """wire v3: two owners, one socket; each request names its owner, and a
    subscribe's stream stays with the owner it named."""
    binary = reference_binary("cardo-proof")
    with tempfile.TemporaryDirectory(prefix="cr-route-", dir="/tmp") as work:
        upstream = os.path.join(work, "host.sock")
        host = run.p.serve_host([binary, "serve", "--socket", upstream, "--routed"], os.path.join(work, "host.log"))
        try:
            with run.front(upstream) as path:
                with contextlib.ExitStack() as stack:
                    def wire(owner=None):
                        w = Wire(path, owner=owner)
                        stack.callback(w.file.close)
                        stack.callback(w.sock.close)
                        return w
                    a, b = wire("a"), wire("b")
                    before_a = a.ok("resync")["result"]
                    before_b = b.ok("resync")["result"]
                    check(before_a["host_incarnation"] != before_b["host_incarnation"],
                          "routing isolation: named owners have distinct incarnations", [before_a, before_b])
                    inventory = wire().ok("owner.list")["result"]
                    check(inventory == {"owners": [{"name": "a", "started": True},
                                                   {"name": "b", "started": True}], "default": "a"},
                          "owner.list reports inventory and default", inventory)
                    check(wire().ok("resync")["result"]["host_incarnation"] == before_a["host_incarnation"],
                          "requests naming no owner use default a")
                    mixed = wire()
                    seen = []
                    for name in ("b", "a", "b"):
                        mixed.owner = name
                        seen.append(mixed.ok("resync")["result"]["host_incarnation"])
                    check(seen == [before_b["host_incarnation"], before_a["host_incarnation"],
                                   before_b["host_incarnation"]],
                          "routing per-request owner: one connection addresses each owner in turn", seen)
                    runs = []
                    for name, w in [("a", a), ("b", b)]:
                        docs = os.path.join(work, name)
                        os.makedirs(docs)
                        p = CardoProfile(docs)
                        r = Run(w, p, docs, path)
                        runs.append((r, p.open(w, "same-document")))
                    ra, da = runs[0]
                    rb, db = runs[1]
                    for w in (a, b):
                        rows = [row for row in w.ok("registry.discover")["result"]["operations"]
                                if row["name"] == V.op("document.inspect")]
                        check(len(rows) == 1 and rows[0]["provider"] == "cardo",
                              "routing inspect discovery: graph.inspect is the wire's on every owner", rows)
                    builtin = b.ok(V.op("document.inspect"), {V.G: "same-document"})["result"]
                    check(all(key in builtin for key in (V.G, "session", "revision", "registry_generation", "nodes")),
                          "routing inspect: every owner answers the built-in shape", builtin)
                    sa = Stream(path, {"kinds": ["receipt"]}, owner="a")
                    sb = Stream(path, {"kinds": ["receipt"]}, owner="b")
                    stack.callback(sa.close)
                    stack.callback(sb.close)
                    baseline_a = a.ok("resync")["result"]
                    baseline_b = b.ok("resync")["result"]
                    rb.commit(db, "only-b")
                    seen = _receipts(sb, 1, "routing isolation: b subscriber sees b commit")
                    time.sleep(0.2)
                    check(not sa.of("receipt"), "routing isolation: a never receives b commit", sa.events)
                    after_a, after_b = a.ok("resync")["result"], b.ok("resync")["result"]
                    check(after_a["cursor"] == baseline_a["cursor"] and after_b["cursor"] > baseline_b["cursor"],
                          "routing isolation: only b cursor advances", [baseline_a, baseline_b, after_a, after_b])
                    check(seen[0]["cursor"] <= after_b["cursor"], "b event cursor belongs to b resync", seen)
                    check("only-b" not in ra.state(da)[2]
                          and "only-b" in {node["id"] for node in after_b[V.GS][db["id"]]["nodes"]},
                          "routing isolation: identical graph names remain owner local")
                    # owner.list stays answered on a subscribed connection.
                    sa.wire.file.write(json.dumps({**ATTRIBUTION, "id": "ol", "op": "owner.list", "args": {}}) + "\n")
                    sa.wire.file.flush()
                    listed = wait_for(lambda: [line for _, line in sa.events if line.get("id") == "ol"], 5,
                                      "owner.list on a subscribed connection is answered", lambda: sa.events)[0]
                    check(listed.get("ok") is True and listed["result"] == inventory,
                          "routing subscribed: owner.list is answered on a subscribed connection", listed)
                    # Host operations need no owner.
                    host_wire = wire()
                    host_result = host_wire.call("routed.inventory")
                    catalog = host_wire.ok("registry.discover")["result"]
                    check(host_result.get("ok") is True and any(
                        op["name"] == "routed.inventory" and op["provider"] == "routed"
                        for op in catalog["operations"]),
                        "routing host operations: answer and discover with no owner", [host_result, catalog])
                    # An owner's operation that takes a host operation's name
                    # stops the owner's catalogue. Reloading or disabling the
                    # provider repairs it.
                    colliding = {"provider": "nvext", "version": "2", "operations": [{
                        "name": "routed.inventory", "description": "Collide with the host's operation.",
                        "input": {"kind": "object", "fields": {}}, "output": {"kind": "json"},
                        "effect": "read", "fences": "none"}]}
                    for op, args in (("registry.reload", {"provider": "nvext", "version": "3"}),
                                     ("registry.disable", {"provider": "nvext"})):
                        host_wire.ok("registry.reload", colliding)
                        collided = host_wire.call("registry.discover")
                        check(collided.get("error", {}).get("code") == "duplicate_operation",
                              "routing collision: discovery refuses", collided)
                        repaired = host_wire.call(op, args)
                        check(repaired.get("ok") is True and host_wire.call("registry.discover").get("ok") is True,
                              f"routing collision: {op} repairs the owner", repaired)
                    # Retirement ends b's stream; requests naming b are refused.
                    retiring = Stream(path, {"kinds": ["receipt"]}, read=False, owner="b")
                    stack.callback(retiring.close)
                    retiring.wire.sock.settimeout(3)
                    host_wire.ok("routed.retire", {"name": "b"})
                    # The retiring owner's own shutdown lines may come first.
                    closed = None
                    try:
                        for _ in range(64):
                            line = Wire.observe(json.loads(retiring.wire.file.readline()))
                            if line.get("event", {}).get("kind") == "closed":
                                closed = line
                                break
                    except (OSError, ValueError):
                        pass
                    retired = b.call("resync")
                    other = a.call("resync")
                    check(closed == {"event": {"kind": "closed"}} and
                          retired.get("error", {}).get("code") == "owner_unknown" and
                          retired.get("error", {}).get("details", {}).get("owners") == ["a"] and
                          other.get("ok") is True,
                          "routing owner retirement: closes subscription, refuses retired owner, preserves other owner",
                          [closed, retired, other])
                    retiring.wire.owner = "a"
                    fresh = retiring.wire.call("resync")
                    check(fresh.get("ok") is True and fresh["result"]["host_incarnation"] == before_a["host_incarnation"],
                          "routing retirement: the closed connection is a fresh request connection", fresh)
                    host_wire.ok("routed.revive", {"name": "b"})
                    names = [row["name"] for row in host_wire.ok("owner.list")["result"]["owners"]]
                    check("b" in names, "routing owner reuse: replacement is listed", names)
                    replacement = b.ok("resync")["result"]
                    check(replacement["host_incarnation"] != before_b["host_incarnation"],
                          "routing owner reuse: requests naming b reach the replacement, a fresh incarnation",
                          replacement)
                    new_doc = rb.p.open(b, "replacement")
                    response = rb.p.write(rb, new_doc, [rb.p.new_edit("new-owner")])
                    check(response.get("ok") is True and
                          response.get("receipt", {}).get("revision_after") == new_doc["revision"] + 1,
                          "routing owner reuse: replacement commit carries its receipt", response)
        finally:
            host.stop()
        host = run.p.serve_host([binary, "serve", "--socket", upstream, "--routed", "--no-default"], os.path.join(work, "host.log"))
        try:
            w = Wire(upstream)
            try:
                check(w.ok("owner.list")["result"]["default"] is None, "no-default inventory")
                required = w.refused("resync", {}, "owner_required", "a request naming no owner")
                check((required.get("details") or {}).get("owners") == ["a", "b"],
                      "routing refusal details: owner_required names the live owners", required)
                w.owner = "b"
                w.ok("resync")
            finally:
                w.file.close()
                w.sock.close()
            with run.front(upstream) as path:
                control = Wire(path)
                try:
                    detached = control.call("session.shutdown", {})
                    check(detached.get("ok") is True and detached.get("result") == {"detached": True},
                          "routing detach: session.shutdown needs no owner", detached)
                    check(control.file.readline() == "", "routing detach: the server closes the detached connection", None)
                finally:
                    control.file.close()
                    control.sock.close()
        finally:
            host.stop()


def _named_owner_fix(error):
    """owner_required/owner_unknown's violation: at `owner`, with a fix that
    names a live owner (quoted, as the address to send)."""
    violations = (error.get("details") or {}).get("violations") or []
    return any(isinstance(v, dict) and v.get("path") == "owner" and isinstance(v.get("fix"), str)
               and re.search(r"[\"'`](a|b)[\"'`]", v["fix"]) for v in violations)


def owners(run):
    """wire v3: owners are named on every request. Two owners each hold a
    graph of the same name, each reached from its own connection; an unknown
    owner refuses owner_unknown and, with no default, a request naming no
    owner refuses owner_required, each with the live owners and a fix."""
    binary = reference_binary("cardo-proof")
    with tempfile.TemporaryDirectory(prefix="cr-own-", dir="/tmp") as work:
        upstream = os.path.join(work, "host.sock")
        host = run.p.serve_host([binary, "serve", "--socket", upstream, "--routed"], os.path.join(work, "host.log"))
        try:
            with run.front(upstream) as path:
                with contextlib.ExitStack() as stack:
                    def wire(owner=None):
                        w = Wire(path, owner=owner)
                        stack.callback(w.file.close)
                        stack.callback(w.sock.close)
                        return w
                    a, b = wire("a"), wire("b")
                    profiles = {}
                    for name in ("a", "b"):
                        docs = os.path.join(work, name)
                        os.makedirs(docs)
                        profiles[name] = CardoProfile(docs)
                    pa, pb = profiles["a"], profiles["b"]
                    ra, rb = Run(a, pa, work, path), Run(b, pb, work, path)
                    graph = f"owners-{os.getpid()}"
                    da = pa.open(a, graph)
                    opened = b.call(V.op("document.open"), {V.G: graph, "durability": {
                        "mode": "explicit_save", "path": os.path.join(work, "b", f"{graph}.cardo.json")}})
                    check(opened.get("ok") is True,
                          "each owner answers its own graph: b opens a graph of the name a already holds", opened)
                    db = {"id": graph, "session": opened["result"]["session"], "revision": opened["result"]["revision"]}
                    ra.commit(da, "only-a")
                    rb.commit(db, "only-b")
                    rb.commit(db, "also-b")
                    ids_a, ids_b = ra.state(da)[2], rb.state(db)[2]
                    check("only-a" in ids_a and not {"only-b", "also-b"} & ids_a
                          and {"only-b", "also-b"} <= ids_b and "only-a" not in ids_b
                          and (da["revision"], db["revision"]) == (1, 2),
                          "each owner answers its own graph: the same name reads back each owner's own nodes",
                          {"a": sorted(ids_a), "b": sorted(ids_b), "revisions": [da["revision"], db["revision"]]})
                    rows = {name: [row["id"] for row in w.ok(V.op("document.query"), {V.G: graph})["result"]["rows"]]
                            for name, w in (("a", a), ("b", b))}
                    check(rows == {"a": ["only-a"], "b": ["also-b", "only-b"]},
                          "each owner answers its own graph: a query reads its owner's rows", rows)
                    # A fence one owner answered means nothing to the other.
                    before = rb.state(db)
                    crossed = b.call(pb.write_op, pb.fenced(da, {"edits": [pb.new_edit("crossed")]}))
                    check(crossed.get("ok") is False, "a fence read from owner a is refused by owner b", crossed)
                    rb.unchanged(db, before, "a fence from the other owner")
                    unknown = wire("missing").refused("resync", {}, "owner_unknown", "a request naming no listed owner")
                    check((unknown.get("details") or {}).get("owners") == ["a", "b"] and _named_owner_fix(unknown),
                          "owner_unknown names the live owners and fixes the address", unknown)
                    check(wire().ok("owner.list")["result"]["default"] == "a", "the routed fixture's default is a")
        finally:
            host.stop()
        host = run.p.serve_host([binary, "serve", "--socket", upstream, "--routed", "--no-default"], os.path.join(work, "host.log"))
        try:
            with run.front(upstream) as path:
                w = Wire(path)
                try:
                    listed = w.ok("owner.list")["result"]
                    check(listed["default"] is None and [row["name"] for row in listed["owners"]] == ["a", "b"],
                          "with no default, owner.list answers default null", listed)
                    required = w.refused("resync", {}, "owner_required", "a request naming no owner, with no default")
                    check((required.get("details") or {}).get("owners") == ["a", "b"] and _named_owner_fix(required),
                          "owner_required names the live owners and fixes the address", required)
                    w.owner = "b"
                    check(w.call("resync").get("ok") is True, "the same request naming an owner is served", None)
                finally:
                    w.file.close()
                    w.sock.close()
        finally:
            host.stop()
