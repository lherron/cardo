import json

from harness import check
from wire_transport import PROTOCOL_MINOR, V, Wire


def discovery(run):
    if run.p.WIRE == 2:
        run.wire.line("{")  # exercise the envelope refusal even in an isolated red leg
    if run.p.WIRE == 2:  # grade the wire contract before the profile projection
        _discovery_contract(run)
    if run.p.name in ("cardo", "cardo-ui"):
        rows = run.wire.ok("registry.discover")["result"]["operations"]
        inspect_rows = [row for row in rows if row["name"] == V.op("document.inspect")]
        check(len(inspect_rows) == 1 and inspect_rows[0]["provider"] == "cardo",
              "reference discovery keeps wire-served inspect", inspect_rows)
    entries = run.p.discovered(run.wire)
    names = [name for name, _ in entries]
    check(all(isinstance(name, str) and name for name in names), "every discovered operation has a name", names)
    check(len(names) == len(set(names)), "discovery names each operation once", names)
    schema = dict(entries).get(run.p.write_op)
    check(isinstance(schema, (dict, str)) and schema, "the write operation is discoverable with its input declaration",
          {"write_op": run.p.write_op, "names": names})

    if run.p.WIRE == 2:
        _observed_errors_declared(run)


# --- discovery, wire v3 §4 -------------------------------------------------------------

DISCOVERY_KEYS = {"generation", "providers", "ring", "operations", "node_types", "node_families",
                  "hierarchies", "edit_kinds", "errors", "fence_kinds"}
NODE_TYPE_KEYS = {"name", "provider", "schema_version", "family", "description", "payload", "parents", "root",
                  "natural_key", "observation", "capabilities", "ports", "edits", "hints"}
HINT_KEYS = {"title_field", "summary_fields", "icon", "sort"}
NONE, READ, WRITE = "none", "read", "write"


def built_ins():
    """Built-in -> (fences_on, effect), `docs/cardo-wire-v3.md` §4, in the graded protocol's names."""
    return {
        V.op("document.open"): (V.DOC, WRITE), V.op("document.close"): (V.DOC, WRITE),
        V.op("document.save"): (V.DOC, WRITE), V.op("document.inspect"): (V.DOC, READ),
        V.op("document.query"): (V.DOC, READ), "query.subscribe": (NONE, READ),
        V.op("document.undo"): (V.DOC, WRITE), V.op("document.redo"): (V.DOC, WRITE), "ids.provision": (V.DOC, WRITE),
        "registry.discover": (NONE, READ), "registry.enable": (NONE, WRITE), "registry.disable": (NONE, WRITE),
        "registry.reload": (NONE, WRITE), "resync": (NONE, READ), "events.subscribe": (NONE, READ),
        "session.shutdown": (NONE, READ),
        "graph.batch": (V.DOC, WRITE),
    }
# A suite-owned provider: check 8 enables and disables it, and a bad hint on
# it must refuse activation. It declares no operation, which would need a
# worker; the generation class covers operations coming and going. Its two
# hierarchies (one refusing deletes, one ordered and cascading) and its
# root: false leaf give node_verbs a hierarchy to test on every target.
PROBE_PARENTS = {"wiresuite.tree": {"types": ["wiresuite.item"]}, "wiresuite.cascade": {"types": ["wiresuite.item"]}}
PROBE = {
    "provider": "wiresuite", "version": "1",
    "hierarchies": [{"name": "wiresuite.tree", "ordered": False},
                    {"name": "wiresuite.cascade", "ordered": True, "sort_key": "authored", "on_delete": "cascade"}],
    "node_types": [{
        "name": "wiresuite.item", "schema_version": 1, "root": True, "description": "a probe node",
        "payload": {"kind": "object", "fields": {"label": {"kind": "string"}}},
        "parents": PROBE_PARENTS,
        "hints": {"title_field": "label", "sort": {"field": "label", "dir": "asc"}}, "edits": "generic",
    }, {
        "name": "wiresuite.leaf", "schema_version": 1, "root": False, "description": "a probe node under an item",
        "payload": {"kind": "object", "fields": {"label": {"kind": "string"}}},
        "parents": PROBE_PARENTS, "edits": "generic",
    }],
    "edit_kinds": [{"name": "wiresuite.touch", "description": "a probe edit",
                    "schema": {"kind": "object", "fields": {"id": {"kind": "string"}}, "required": ["id"]}}],
}


def _discover(run):
    response = run.wire.ok(run.p.discover_op)
    return response["result"]


def _named(entries, key="name"):
    return {entry.get(key): entry for entry in entries if isinstance(entry, dict)}


def _probe_names(result):
    return {(family, entry.get("name")) for family in ("operations", "node_types", "edit_kinds", "hierarchies")
            for entry in result.get(family, []) if entry.get("provider") == PROBE["provider"]}


def _observed_errors_declared(run):
    errors = _named(_discover(run)["errors"], "code")
    missing = sorted(Wire.observed_refusals - set(errors))
    check(not missing, "every observed refusal code is declared in discovery", missing)


def _discovery_contract(run):
    p = run.p
    result = _discover(run)
    # 1. one object with exactly the §1.1 keys
    # `sources` (§3.7) is optional: a kernel that has not taken it (arris) omits it.
    # So is `subscriptions` (subscriptions §7): only a kernel given a registry has it.
    marker = "protocol"
    # Protocol 3 adds the batch deadline (§7.1) and declared app-feed edges (lattice §7.1).
    batch_key = {"batch_seconds_max", "feeds"}
    # The owner's pure read also feeds app status and graph moves. These
    # internal members, like card inputs, must never expand public discovery.
    internal_keys = {"guides", "graphs", "unavailable", "graphs_directory"}
    check(isinstance(result, dict) and internal_keys.isdisjoint(result)
          and set(result) - {"sources", "subscriptions"} == DISCOVERY_KEYS | {marker} | batch_key,
          "discovery answers one object with exactly the protocol 3 keys",
          sorted(result) if isinstance(result, dict) else result)
    check(result["protocol"] == {"major": 3, "minor": PROTOCOL_MINOR}, f"the shape marker is protocol: {{major: 3, minor: {PROTOCOL_MINOR}}}",
          result["protocol"])
    check(isinstance(result["generation"], int), "discovery carries the registry generation", result["generation"])
    for family, key in [("operations", "name"), ("node_types", "name"), ("node_families", "name"),
                        ("hierarchies", "name"), ("edit_kinds", "name"), ("errors", "code"), ("providers", "name")]:
        entries = result[family]
        check(isinstance(entries, list), f"{family} is an array", entries)
        listed = [entry.get(key) for entry in entries]
        check(listed == sorted(listed), f"{family} is sorted by {key}", listed)
        if family != "providers":
            check(all(isinstance(entry.get("provider"), str) and entry["provider"] for entry in entries),
                  f"every {family} entry names its provider", entries)
    # 2. every operation is fully described; every built-in is present as listed
    operations = _named(result["operations"])
    for name, op in operations.items():
        check(op.get("fences_on") in (V.DOC, NONE) and op.get("effect") in (READ, WRITE)
              and op.get("kind") in ("command", "ingest") and isinstance(op.get("description"), str)
              and isinstance(op.get("input"), dict) and op["input"].get("kind") == "object"
              and isinstance(op.get("output"), dict) and isinstance(op["output"].get("kind"), str),
              f"operation {name} carries fences_on, effect, kind, provider, description and schemas", op)
        if p.IDEMPOTENCY_KEY:
            key = op.get("idempotency", "absent")
            check(key is None or isinstance(key, dict) and set(key) == {"field", "horizon_s"}
                  and isinstance(key["field"], str) and isinstance(key["horizon_s"], int) and key["horizon_s"] >= 1,
                  f"operation {name} carries idempotency: null or {{field, horizon_s}} (§10, I2)", op)
    for canonical, (name, provider, fences_on, effect) in p.builtin_operations().items():
        op = operations.get(name)
        check(op is not None and op.get("provider") == provider, f"built-in {name} is discovered under cardo",
              sorted(operations))
        check((op["fences_on"], op["effect"]) == (fences_on, effect),
              f"built-in {name} is fences_on {fences_on}, effect {effect}", op)
    # 3. the write op writes; the read ops read
    write = operations.get(p.write_op)
    check(write is not None and write.get("effect") == WRITE, "the write operation's effect is write",
          {"write_op": p.write_op, "entry": write})
    for name in (V.op(p.read_op), V.op("document.inspect")):
        check(operations.get(name, {}).get("effect") == READ, f"{name}'s effect is read", operations.get(name))
    # 4. node types are fully described
    node_types = result["node_types"]
    check(node_types, "node_types is non-empty", node_types)
    hierarchies = set(_named(result["hierarchies"]))
    for entry in node_types:
        check(NODE_TYPE_KEYS <= set(entry), f"node type {entry.get('name')} carries every required wire key",
              sorted(NODE_TYPE_KEYS - set(entry)))
        check(entry["payload"].get("kind") == "object", f"node type {entry['name']}'s payload is an object", entry)
        check(entry["edits"] in ("generic", "domain_only"), f"node type {entry['name']}'s edits is an enum", entry)
        check(isinstance(entry["hints"], dict) and set(entry["hints"]) <= HINT_KEYS,
              f"node type {entry['name']}'s hints has only the four allowed keys", entry["hints"])
        check(isinstance(entry["description"], str), f"node type {entry['name']} has a string description", entry)
        check(set(entry["parents"]) <= hierarchies, f"node type {entry['name']}'s parents name declared hierarchies",
              {"parents": entry["parents"], "hierarchies": sorted(hierarchies)})
    # 5. the write op's edit kinds, each with an object schema
    edit_kinds = _named(result["edit_kinds"])
    for name in p.edit_kinds:
        kind = edit_kinds.get(name)
        check(kind is not None, f"the profile's edit kind {name} is among the kinds discovery lists "
              "(set the profile's edit_kinds to what the host declares)", sorted(edit_kinds))
        check(isinstance(kind.get("schema"), dict) and kind["schema"].get("kind") == "object",
              f"edit kind {name} has an object schema", kind)
    # 6. the error vocabulary
    errors = _named(result["errors"], "code")
    for code in p.stale_codes + ["lag"] + ["owner_required", "owner_unknown"]:
        check(code in errors and isinstance(errors[code].get("description"), str) and errors[code]["description"],
              f"error {code} is declared with a description", sorted(errors))
    # 7. the ring bound (the replay class cross-checks it against behaviour)
    ring = result["ring"]
    check(isinstance(ring, dict) and {"events", "bytes"} <= set(ring) <= {"events", "bytes", "per", "class"}
          and all(isinstance(ring[k], int) and ring[k] >= 1 for k in ("events", "bytes"))
          and ring.get("per", "kernel") in ("kernel", V.DOC)
          and ring.get("class", "live") == "live",
          "ring is {events, bytes, per?, class?}, both positive, per kernel or document (§3.6), "
          "of the live class (subscriptions §7)", ring)
    kinds = result["fence_kinds"]
    check(isinstance(kinds, list) and kinds and set(kinds) <= {V.WHOLE, "node_scoped"},
          "discovery declares supported fence kinds", kinds)
    # 8. A profile supplies its kernel's provider lifecycle vocabulary.
    p.discovery_lifecycle(run)


def _discovery_probe(run):
    run.wire.call("registry.disable", {"provider": PROBE["provider"]})  # a crashed earlier run may have left it
    bad = json.loads(json.dumps(PROBE))
    bad["node_types"][0]["hints"] = {"title_field": "no_such_field"}
    error = run.wire.refused("registry.enable", bad, "activation_refused", "a hint naming an undeclared field")
    check("hint_field" in json.dumps(error), "the refusal names rule hint_field", error)
    expected = {("node_types", "wiresuite.item"), ("node_types", "wiresuite.leaf"), ("edit_kinds", "wiresuite.touch"),
                ("hierarchies", "wiresuite.tree"), ("hierarchies", "wiresuite.cascade")}
    check(not _probe_names(_discover(run)), "the probe provider is absent before enable", None)
    run.wire.ok("registry.enable", PROBE)
    try:
        on = _discover(run)
        check(_probe_names(on) == expected, "enabling a provider adds its node types, edit kinds and hierarchies",
              sorted(_probe_names(on)))
        item = _named(on["node_types"])["wiresuite.item"]
        check(item["hints"] == PROBE["node_types"][0]["hints"] and item["edits"] == "generic"
              and item["description"] == "a probe node", "a node type's hints, edits and description round-trip",
              item)
    finally:
        run.wire.ok("registry.disable", {"provider": PROBE["provider"]})
    check(not _probe_names(_discover(run)), "disabling a provider removes its node types and edit kinds too",
          sorted(_probe_names(_discover(run))))


def client_write_ops(run):
    """The kernel's client write ops (`docs/cardo-wire-v3.md` §0): command ops of a
    provider other than cardo (whose built-ins undo, redo and ids.provision
    are the kernel's, not a client write surface) with effect write and
    fences_on document."""
    operations = run.wire.ok("registry.discover")["result"].get("operations", [])
    return sorted(op["name"] for op in operations if isinstance(op, dict) and op.get("provider") != "cardo"
                  and op.get("kind") == "command" and op.get("effect") == WRITE and op.get("fences_on") == V.DOC)


def graph_available(run):
    """A graph/type/ingest surface, as discovered before lifecycle probes."""
    catalog = _discover(run)
    fixture = getattr(run.p, "GENERATION_FIXTURE", None)
    fixture_providers = {PROBE["provider"]}
    if fixture is not None:
        fixture_providers.add(fixture["provider"])
    types = [t for t in catalog.get("node_types", [])
             if t.get("provider") != "cardo" and t.get("provider") not in fixture_providers]
    if types or any(op.get("provider") != "cardo" and
                    (op.get("kind") == "ingest" or op.get("fences_on") == V.DOC)
                    for op in catalog.get("operations", [])):
        return True
    return bool(run.wire.ok("kernel.status")["result"].get("graphs"))
