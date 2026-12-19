import json
import uuid

from harness import check
from wire_discovery import PROBE, WRITE, _discover, _named, client_write_ops
from wire_fixture import _at, _history, _write
from wire_read import check_history_refusal, history_refusal
from wire_transport import V, Wire, _detail_payload, _violations


def revision(run):
    p = run.p
    doc = run.doc("revision")
    session, created, ids0 = run.state(doc)
    check(created == p.created_revision == doc["revision"], "a created document starts at the profile's created revision",
          {"created": created, "profile": p.created_revision})
    first = run.commit(doc, "a")
    second = run.commit(doc, "b")
    check(p.receipt_id(first) and p.receipt_id(second) and p.receipt_id(first) != p.receipt_id(second),
          "each commit carries its own receipt id", [p.receipt_id(first), p.receipt_id(second)])
    _, revision_now, ids2 = run.state(doc)
    check(revision_now == doc["revision"] and {"a", "b"} <= ids2, "the readback shows the committed revision and nodes",
          {"revision": revision_now, "ids": sorted(ids2)})
    if check_history_refusal(run, doc):
        check_history_refusal(run, doc, redo=True)
        return
    for redo, expect in [(False, ids2 - {"b"}), (False, ids0), (True, ids2 - {"b"})]:
        response = p.undo(run.wire, doc, redo=redo)
        check(response.get("ok") is True, f"{'redo' if redo else 'undo'} succeeds", response)
        after = p.committed_revision(response)
        check(after == doc["revision"] + 1, "undo and redo advance the revision by one, never backwards",
              {"before": doc["revision"], "after": after})
        doc["revision"] = after
        check(run.state(doc)[2] == expect, "undo and redo restore the authored nodes verbatim",
              {"expected": sorted(expect), "got": sorted(run.state(doc)[2])})
    run.commit(doc, "c")
    before = run.state(doc)
    run.wire.refused(*_history(p, doc, redo=True), p.codes["history_unavailable"], "a redo after a fresh edit")
    run.unchanged(doc, before, "a refused redo")
    for _ in range(2):
        check(p.undo(run.wire, doc).get("ok") is True, "undo succeeds", None)
        doc["revision"] += 1
    before = run.state(doc)
    run.wire.refused(*_history(p, doc), p.codes["history_unavailable"], "an undo with nothing to undo")
    run.unchanged(doc, before, "a refused undo")


def atomicity(run):
    p = run.p
    doc = run.doc("atomic")
    run.commit(doc, "kept")
    run.refused_write(doc, p.fenced(doc, {"edits": [p.new_edit("partial"), p.bad_edit()]}), "batch_refused",
                      "a batch whose second edit is invalid")
    check("partial" not in run.state(doc)[2], "no edit of a refused batch lands", sorted(run.state(doc)[2]))
    run.commit(doc, "after")


def persistence(run):
    p, wire = run.p, run.wire
    doc = run.doc("persist")
    run.commit(doc, "p-1", "p-2")
    session, wire_revision, ids = run.state(doc)
    path = run.path(f"{doc['id']}.json")
    p.save(wire, doc, path)
    with open(path, "rb") as handle:
        raw = handle.read()
    saved = json.loads(raw)
    check(raw.endswith(b"\n"), "the saved file ends with a newline", raw[-40:].decode(errors="replace"))
    check(sorted(saved) == sorted(["cardo_doms", "format", "format_version", "document_id", "revision", "nodes"]),
          "the saved file is a cardo doms file", sorted(saved))
    check(saved["cardo_doms"] == 1 and saved["format"] == p.format and saved["format_version"] == 1
          and saved["document_id"] == doc["id"], "the file names cardo_doms 1, its format and version 1, and the document",
          {key: saved[key] for key in saved if key != "nodes"})
    check(saved["revision"] == wire_revision - p.created_revision, "the file carries the core revision",
          {"file": saved["revision"], "wire": wire_revision, "created_revision": p.created_revision})
    node_ids = [node["id"] for node in saved["nodes"]]
    check(node_ids == sorted(node_ids) and ids <= {p.logical(node) for node in saved["nodes"]}, "nodes are saved in id order, every authored node included",
          node_ids)
    new_session, loaded_revision = p.load(wire, doc, path)
    check(loaded_revision == wire_revision, "a load restores the saved revision",
          {"saved": wire_revision, "loaded": loaded_revision})
    check(new_session != session and new_session.startswith("s-"), "a load mints a new s- session",
          {"old": session, "new": new_session})
    old = dict(doc)
    doc["session"] = new_session
    check(run.state(doc) == (new_session, wire_revision, ids), "a load restores the nodes", sorted(run.state(doc)[2]))
    run.refused_write(doc, p.fenced(old, {"edits": [p.new_edit("late")]}), "stale_session",
                      "a write fenced by the session from before the load")
    run.commit(doc, "p-3")
    for key, value in [("format_version", 2), ("cardo_doms", 2), ("format", "someone.else")]:
        foreign = dict(saved, **{key: value}, document_id=f"{doc['id']}-foreign")
        foreign_path = run.path(f"{doc['id']}-foreign-{key}.json")
        with open(foreign_path, "w") as handle:
            json.dump(foreign, handle)
        before = run.state(doc)
        response = p.load_foreign(wire, doc, foreign_path, foreign["document_id"])
        check(response.get("ok") is False and response["error"]["code"] == p.codes["format_unsupported"],
              f"a file with {key}={value!r} is refused", response)
        run.unchanged(doc, before, f"a refused load of {key}={value!r}")


def generation(run):
    p, wire = run.p, run.wire
    check(p.provider_declared(wire), "the provider's declaration is discoverable before disable", None)
    off = p.provider_off(wire)
    try:
        check(not p.provider_declared(wire), "a disabled provider's declaration leaves discovery", None)
    finally:
        on = p.provider_on(wire)
    check(isinstance(off, int) and isinstance(on, int) and on > off, "each registry change answers a higher generation",
          {"disable": off, "enable": on})
    check(p.provider_declared(wire), "a re-enabled provider's declaration returns to discovery", None)


# --- node_verbs, `docs/cardo-wire-v3.md` §14 -----------------------------------------------------------

VERBS = ["node.link", "node.patch", "node.remove", "node.set", "node.unlink"]


def generic_types(run):
    """The node types a kernel declares edits: generic, the suite's probe
    aside. None means the node_verbs class is N/A (foundry: observations
    are ingest-owned), derived from discovery like client_write_ops."""
    types = run.wire.ok("registry.discover")["result"].get("node_types", [])
    return sorted(t["name"] for t in types if isinstance(t, dict) and t.get("edits") == "generic"
                  and t.get("provider") != PROBE["provider"])


def _nodes(run, doc):
    result = run.wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]
    return result["session"], result["revision"], {node["id"]: node for node in result["nodes"]}


def _verb_args(run, doc, args):
    return run.p.fenced(doc, dict(args, **{V.G: doc["id"]}))


def _verb(run, doc, op, args, target=None):
    """A fenced verb that must commit; answers its receipt."""
    response = run.wire.call(op, target or _verb_args(run, doc, args))
    check(response.get("ok") is True and "receipt" in response, f"{op} commits with a receipt",
          {"args": args, "response": response})
    receipt = response["receipt"]
    check(receipt["operation"] == op and receipt["revision_after"] == doc["revision"] + 1,
          f"{op}'s receipt names the verb and advances the revision by one", receipt)
    doc["revision"] = receipt["revision_after"]
    return receipt


def _verb_refused(run, doc, op, args, code, claim, target=None):
    before = _nodes(run, doc)
    error = run.wire.refused(op, target or _verb_args(run, doc, args), code, claim)
    after = _nodes(run, doc)
    check(after == before, f"{claim}: nothing changed (session, revision, nodes)",
          {"before": before[:2], "after": after[:2], "nodes_equal": after[2] == before[2]})
    return error


def node_verbs(run):
    p, wire = run.p, run.wire
    result = _discover(run)
    operations = _named(result["operations"])
    for name in VERBS:
        op = operations.get(name, {})
        check(op.get("provider") == "cardo" and (op.get("fences_on"), op.get("effect")) == (V.DOC, WRITE),
              f"{name} is discovered under cardo, fences_on document, effect write", op)
    check(p.verb_type in generic_types(run) and getattr(p, "domain_only_type", None) not in generic_types(run),
          "the profile's generic type is declared generic and its domain_only type is not", generic_types(run))
    errors = _named(result["errors"], "code")
    check(errors.get("edit_refused", {}).get("provider") == "cardo", "edit_refused is a base-provider error",
          sorted(errors))
    # An observation type may not declare edits: generic (a cardo.* type is
    # refused at enable already, by its reserved prefix).
    observed = {"provider": "wiresuite-obs", "version": "1", "node_types": [{
        "name": "wiresuite-obs.o", "schema_version": 1, "root": True, "observation": True, "edits": "generic",
        "payload": {"kind": "object", "fields": {}}}]}
    error = wire.refused("registry.enable", observed, "activation_refused", "edits: generic on an observation type")
    check("generic_edits_reserved" in json.dumps(error), "the refusal names rule generic_edits_reserved", error)
    set_path, unset_path = p.verb_paths
    doc = run.doc("verbs")
    links = p.verb_scaffold(run, doc)

    # 1. node.set creates under a whole-document fence, then replaces.
    receipt = _verb(run, doc, "node.set", {"id": "g-1", "type": p.verb_type, "payload": p.verb_payload(1),
                                           "links": links})
    check(receipt["created"] == ["g-1"], "node.set's receipt names the created node", receipt)
    node = _nodes(run, doc)[2].get("g-1")
    check(node is not None and node["type"] == p.verb_type and node["payload"] == p.verb_payload(1)
          and all(node["hierarchies"].get(h) == link for h, link in links.items()),
          "inspect shows the set node with its payload and links", node)
    receipt = _verb(run, doc, "node.set", {"id": "g-1", "type": p.verb_type, "payload": p.verb_payload(2)})
    check(receipt["touched"] == ["g-1"] and not receipt["created"], "node.set again replaces the node (touched)",
          receipt)
    node = _nodes(run, doc)[2]["g-1"]
    check(node["payload"] == p.verb_payload(2) and all(node["hierarchies"].get(h) == l for h, l in links.items()),
          "a replace swaps the payload and keeps the links", node)
    _verb_refused(run, doc, "node.set", {"id": "g-x", "type": "no.such.type", "payload": {}},
                  "unknown_declaration", "node.set of an undeclared type")

    # 2. node.patch sets one path, unsets another, and refuses a missing node.
    _verb(run, doc, "node.patch", {"id": "g-1", "set": {set_path: 5}})
    payload = _nodes(run, doc)[2]["g-1"]["payload"]
    expected = p.verb_payload(2)
    _at(expected, set_path.rsplit(".", 1)[0])[set_path.rsplit(".", 1)[1]] = 5
    check(payload == expected, "node.patch changes only the set path", {"payload": payload, "expected": expected})
    _verb(run, doc, "node.patch", {"id": "g-1", "unset": [unset_path]})
    payload = _nodes(run, doc)[2]["g-1"]["payload"]
    del _at(expected, unset_path.rsplit(".", 1)[0])[unset_path.rsplit(".", 1)[1]]
    check(payload == expected, "node.patch unset removes only that path", {"payload": payload, "expected": expected})
    _verb_refused(run, doc, "node.patch", {"id": "no-such-node", "set": {set_path: 1}}, "node_missing",
                  "node.patch of a missing node")

    domain_only = getattr(p, "domain_only_type", None)
    if domain_only in _named(result["node_types"]) and client_write_ops(run):
        # 5. Every verb on a domain_only type refuses edit_refused, before staging.
        _write(run, doc, [p.put_edit("d-1", p.domain_only_type, {"name": "d"})])
        domain_id = next(row["id"] for row in _nodes(run, doc)[2].values() if row["type"] == p.domain_only_type and p.logical(row) == "d-1")
        for op, args in [("node.set", {"id": "d-2", "type": p.domain_only_type, "payload": {}}),
                         ("node.set", {"id": domain_id, "type": p.domain_only_type, "payload": {}}),
                         ("node.patch", {"id": domain_id, "set": {"x": 1}}),
                         ("node.link", {"id": domain_id, "hierarchy": "h", "parent": "g-1"}),
                         ("node.unlink", {"id": domain_id, "hierarchy": "h"}),
                         ("node.remove", {"id": domain_id})]:
            error = _verb_refused(run, doc, op, args, "edit_refused", f"{op} on a domain_only {p.domain_only_type}")
            check(_detail_payload(error) == {"type": p.domain_only_type, "edits": "domain_only"},
                  f"{op}'s edit_refused names the type", error)

    else:
        print(f"N/A   {p.name} node_verbs domain-only refusal: no declared product-written domain-only fixture")

    # 6. Fences: a stale node read refuses stale_read, a stale revision stale_revision.
    read = {"kind": "node", "id": "g-1", "revision": _nodes(run, doc)[2]["g-1"]["updated_revision"]}
    _verb(run, doc, "node.patch", {"id": "g-1", "set": {set_path: 6}},
          target=p.node_scoped(doc, {"id": "g-1", "set": {set_path: 6}}, [read]))
    _verb_refused(run, doc, "node.patch", {}, "stale_read", "node.patch under a stale node read",
                  target=p.node_scoped(doc, {"id": "g-1", "set": {set_path: 7}}, [read]))
    _verb_refused(run, doc, "node.patch", {}, "stale_revision", "node.patch under a stale whole-document fence",
                  target=p.fenced(doc, {"id": "g-1", "set": {set_path: 7}}, revision=doc["revision"] - 1))

    # 7. A domain's validate still judges a generic verb.
    for op, args, rule in p.pane_law(run, doc) or []:
        error = _verb_refused(run, doc, op, args, "edit_rejected", f"{op} breaking {rule}")
        check(rule in error.get("message", ""), f"{op}'s refusal names {rule}", error)

    # 4 (first half). node.remove deletes.
    receipt = _verb(run, doc, "node.remove", {"id": "g-1"})
    check(receipt["deleted"] == ["g-1"] and "g-1" not in _nodes(run, doc)[2], "node.remove deletes the node",
          receipt)

    # 3 and 4 on the probe's hierarchies: link, unlink, root_not_allowed,
    # delete_has_child under on_delete refuse, cascade under on_delete cascade.
    if p.verb_type == "leaf":  # cardo-ui: the tree hierarchy directly, with an order
        doc = run.doc("verbs-tree")
        links = p.verb_scaffold(run, doc)
        tab2 = p._tab(run, doc, "t2")
        _verb(run, doc, "node.set", {"id": "g-t", "type": "leaf", "payload": p.verb_payload(1), "links": links})
        _verb(run, doc, "node.link", {"id": "g-t", "hierarchy": "tree", "parent": tab2, "order": "q"})
        check(_nodes(run, doc)[2]["g-t"]["hierarchies"]["tree"] == {"parent": tab2, "order": "q"},
              "node.link moves a leaf under another tab at the given order", _nodes(run, doc)[2]["g-t"])
        _verb_refused(run, doc, "node.unlink", {"id": "g-t", "hierarchy": "tree"}, "root_not_allowed",
                      "node.unlink of a leaf, which may not be a root")
    wire.call("registry.disable", {"provider": PROBE["provider"]})  # a crashed earlier run may have left it
    wire.ok("registry.enable", PROBE)
    try:
        doc = run.doc("verbs-probe")
        item = lambda node_id, **links: _verb(run, doc, "node.set", {
            "id": node_id, "type": "wiresuite.item", "payload": {"label": node_id}, "links": links})
        item("p-1")
        item("c-1")
        _verb(run, doc, "node.link", {"id": "c-1", "hierarchy": "wiresuite.tree", "parent": "p-1"})
        check(_nodes(run, doc)[2]["c-1"]["hierarchies"]["wiresuite.tree"] == {"parent": "p-1"},
              "node.link puts a child under its parent", _nodes(run, doc)[2]["c-1"])
        _verb(run, doc, "node.unlink", {"id": "c-1", "hierarchy": "wiresuite.tree"})
        check(_nodes(run, doc)[2]["c-1"]["hierarchies"]["wiresuite.tree"] == {"parent": None},
              "node.unlink makes the child a root", _nodes(run, doc)[2]["c-1"])
        _verb(run, doc, "node.link", {"id": "c-1", "hierarchy": "wiresuite.cascade", "parent": "p-1", "order": "a"})
        check(_nodes(run, doc)[2]["c-1"]["hierarchies"]["wiresuite.cascade"] == {"parent": "p-1", "order": "a"},
              "node.link carries the order in an ordered hierarchy", _nodes(run, doc)[2]["c-1"])
        _verb_refused(run, doc, "node.link", {"id": "c-1", "hierarchy": "wiresuite.cascade", "parent": "p-1"},
                      "order_missing", "node.link without an order in an authored-order hierarchy")
        # A node is linked in every hierarchy, so a probe root: false type lives
        # only where the probe's are the only hierarchies. cardo-ui proved
        # root_not_allowed on its own tree above.
        others = sorted(set(_named(result["hierarchies"])) - set(_named(PROBE["hierarchies"])))
        if others and p.verb_type != "leaf":
            print(f"N/A   {p.name} node_verbs root_not_allowed: the host declares hierarchies of its own: "
                  f"{', '.join(others)}")
        elif not others:
            _verb(run, doc, "node.set", {"id": "l-1", "type": "wiresuite.leaf", "payload": {"label": "l"}, "links": {
                "wiresuite.tree": {"parent": "p-1"}, "wiresuite.cascade": {"parent": "p-1", "order": "b"}}})
            _verb_refused(run, doc, "node.unlink", {"id": "l-1", "hierarchy": "wiresuite.tree"}, "root_not_allowed",
                          "node.unlink of a root: false type")
        item("r-1")
        item("rc-1", **{"wiresuite.tree": {"parent": "r-1"}})
        _verb_refused(run, doc, "node.remove", {"id": "r-1"}, "delete_has_child",
                      "node.remove of a parent with a child under on_delete refuse")
        item("q-1")
        item("d-1", **{"wiresuite.cascade": {"parent": "q-1", "order": "a"}})
        receipt = _verb(run, doc, "node.remove", {"id": "q-1"})
        check(receipt["deleted"] == ["d-1", "q-1"], "node.remove cascades under on_delete cascade", receipt)
    finally:
        wire.ok("registry.disable", {"provider": PROBE["provider"]})


# --- batch, wire v3 §7.1 -----------------------------------------------------------


def _batch(run, doc, calls, target=None):
    return run.wire.call("graph.batch", target or run.p.fenced(doc, {V.G: doc["id"], "calls": calls}))


def _batch_refused(run, doc, calls, code, claim, target=None):
    before = _nodes(run, doc)
    response = _batch(run, doc, calls, target)
    error = response.get("error") if isinstance(response.get("error"), dict) else {}
    check(response.get("ok") is False and error.get("code") == code, f"{claim}: graph.batch refuses {code}", response)
    Wire.observe(response)
    after = _nodes(run, doc)
    check(after == before, f"{claim}: no call of a refused batch lands (session, revision, nodes)",
          {"before": before[:2], "after": after[:2], "landed": sorted(set(after[2]) - set(before[2]))})
    return error


def _without_key(declarations, op):
    for entry in declarations["operations"]:
        if entry["name"] == op:
            entry.pop("idempotency", None)
    return declarations


def batch(run):
    """Queued batches (wire v3 §7.1, design §5.7): one commit or nothing."""
    p, wire = run.p, run.wire
    result = _discover(run)
    op = _named(result["operations"]).get("graph.batch", {})
    check(op.get("provider") == "cardo" and (op.get("fences_on"), op.get("effect"), op.get("kind")) ==
          (V.DOC, WRITE, "command") and op.get("holds") is False and op.get("idempotency") is None,
          "graph.batch is a cardo built-in: fences_on graph, effect write, command", op)
    seconds = result.get("batch_seconds_max")
    check(isinstance(seconds, int) and not isinstance(seconds, bool) and seconds >= 1,
          "discovery declares batch_seconds_max, a positive integer", seconds)
    generic = getattr(p, "verb_type", None) in generic_types(run)
    writes = client_write_ops(run)
    if not generic and not writes:
        graph = f"batch-readonly-{uuid.uuid4().hex[:6]}"
        opened = wire.ok("graph.open", {"graph":graph, "durability":{"mode":"none"},
                                       "rebuildable":True, "ingest_only":True})["result"]
        doc = {"id":graph, "session":opened["session"], "revision":opened["revision"]}
        before = run.state(doc)
        response = _batch(run, doc, [{"op":"node.set", "args":{"id":"readonly-probe", "type":"no.generic.type", "payload":{}}}])
        expected = history_refusal(run, doc)
        check(expected is not None, "a graph without client writes declares its read-only policy", doc)
        check(response.get("error", {}).get("code") == expected, "a batch against the read-only graph refuses cleanly", response)
        _violations(response["error"], "an ingest-only batch refusal")
        run.unchanged(doc, before, "a refused read-only batch")
        return
    set_path = p.verb_paths[0] if generic else None

    # 1. Calls apply in order to one candidate; one revision, receipt and undo step.
    # Graph names are unique per run: the red leg's two breaks share a host.
    stem = f"batch-{uuid.uuid4().hex[:6]}"
    doc = run.doc(stem)
    links = p.verb_scaffold(run, doc) if generic else {}
    before = _nodes(run, doc)
    replacement = None
    calls = [{"op": "node.set", "args": {"id": "b-1", "type": p.verb_type, "payload": p.verb_payload(1),
                                         "links": links}},
             {"op": "node.patch", "args": {"id": "b-1", "set": {set_path: 7}}},
             ({"op": p.write_op, "args": {"edits": [p.new_edit("b-2")]}} if p.write_op in writes else
              {"op":"node.set", "args":{"id":"b-2", "type":p.verb_type, "payload":p.verb_payload(1), "links":links}})] if generic else []
    if not generic:
        replacement = p.put_edit("b-1", p.query_types["metric"], {"name":"later", "n":7})
        calls = [{"op":p.write_op, "args":{"edits":[p.new_edit("b-1")]}},
                 {"op":p.write_op, "args":{"edits":[p.new_edit("b-2")]}},
                 {"op":p.write_op, "args":{"edits":[replacement]}}]
    response = _batch(run, doc, calls)
    check(response.get("ok") is True and "receipt" in response,
          "a later call sees what an earlier one left: node.patch (call 1) of the node call 0 set commits", response)
    receipt = response["receipt"]
    def identity(row):
        # node.set preserves its explicit id; product writes may mint theirs.
        if generic and row["id"] in ({"b-1", "b-2"} if not writes else {"b-1"}):
            return row["id"]
        return p.logical(row)
    check(receipt["operation"] == "graph.batch" and receipt["revision_after"] == doc["revision"] + 1
          and {"b-1", "b-2"} <= {identity(row) for row in _nodes(run, doc)[2].values() if row["id"] in receipt["created"]},
          "the batch commits one receipt and one revision naming every call's nodes", receipt)
    results = response["result"].get("results")
    check(isinstance(results, list) and len(results) == len(calls), "results has one entry per call, in order",
          response["result"])
    doc["revision"] = receipt["revision_after"]
    node = next((row for row in _nodes(run, doc)[2].values() if identity(row) == "b-1"), {})
    check((p.carries(node, replacement) if replacement is not None else
           _at(node.get("payload", {}), set_path.rsplit(".", 1)[0]).get(set_path.rsplit(".", 1)[1]) == 7),
          "the committed node carries the later call's patch", node)
    if not check_history_refusal(run, doc):
        undone = p.undo(wire, doc)
        check(undone.get("ok") is True and _nodes(run, doc)[2] == before[2],
              "one undo restores the graph as it was before the batch", undone)
        doc["revision"] += 1

    # 2. A refused call refuses the batch, names the call, and commits nothing.
    if writes:
        refused_calls = [calls[0], {"op":p.write_op, "args":{"edits":[p.new_edit("r-2")]}},
                         {"op":p.write_op, "args":{"edits":[p.bad_edit()]}}]
        expected_code = V.code(p.codes["batch_refused"])
    else:
        refused_calls = [calls[0], calls[2], {"op":"node.set", "args":{"id":"bad", "type":"no.such.type", "payload":{}}}]
        expected_code = "unknown_declaration"
    error = _batch_refused(run, doc, refused_calls, expected_code, "a batch whose third call refuses")
    check(error.get("details", {}).get("call") == {"index": 2, "op": refused_calls[2]["op"]},
          "the refusal carries details.call {index: 2, op}", error)

    # 3. What a batch does not run, and its bounds.
    for bad, why in [({"op": V.op(p.read_op), "args": {} if p.read_op != "document.inspect" else {}}, "a read"),
                     ({"op": "ids.provision", "args": {"count": 1}}, "a built-in other than node.*")]:
        error = _batch_refused(run, doc, [calls[0], bad], "batch_call_unsupported", f"a batch with {why}")
        check(error.get("details", {}).get("call") == {"index": 1, "op": bad["op"]},
              f"batch_call_unsupported names {why}'s index", error)
    _batch_refused(run, doc, [calls[0]] * 1001, "batch_too_large", "a batch of 1,001 calls")
    _batch_refused(run, doc, calls[:1], "stale_revision", "a batch under a stale fence",
                   target=p.fenced(doc, {V.G: doc["id"], "calls": calls[:1]}, revision=doc["revision"] - 1))
    _batch_refused(run, doc, calls[:1], V.code(p.codes["fence_missing"]), "a batch with no fence",
                   target={V.G: doc["id"], "calls": calls[:1]})

    # 4. The domain's rules run once, on the final candidate.
    for law_calls in p.batch_law(run, doc) or []:
        response = _batch(run, doc, law_calls)
        check(response.get("ok") is True, "the rules judge the final candidate, not each call", response)
        doc["revision"] = response.get("receipt", {}).get("revision_after", doc["revision"])

    # 5. A worker's call reads the candidate the earlier calls left.
    if p.provider_declared(wire) and p.idempotent_op == "nvext.stamp":
        error = _batch_refused(run, doc, [calls[0], {"op": "nvext.stamp", "args": {"id": "s-0"}}],
                               "batch_call_unsupported", "a batch with an idempotent operation")
        wire.ok("registry.reload", _without_key(p._nvext(), "nvext.stamp"))
        try:
            work = run.doc(f"{stem}-worker")
            response = _batch(run, work, [
                {"op": "node.set", "args": {"id": "w-1", "type": "metric", "payload": p.verb_payload(1)}},
                {"op": "node.set", "args": {"id": "w-2", "type": "metric", "payload": p.verb_payload(2)}},
                {"op": "nvext.stamp", "args": {"id": "w-s"}}])
            check(response.get("ok") is True and response["result"]["results"][2] == {"count": 2},
                  "a worker call sees the two records the calls before it set", response)
            check(set(response.get("receipt", {}).get("created", [])) == {"w-1", "w-2", "w-s"},
                  "the worker's edits commit in the same receipt", response.get("receipt"))
        finally:
            p.idempotent_reload(wire)
