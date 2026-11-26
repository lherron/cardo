import copy
import json
import os

from harness import check
from wire_discovery import PROBE, _discover, _named
from wire_fixture import _write
from wire_transport import Wire, _violations


# --- assertion classes -----------------------------------------------------------


def envelope(run):
    wire, p = run.wire, run.p
    for request_id in ["e-1", 7]:
        response = wire.line(json.dumps({"id": request_id, "op": p.discover_op, "args": {}}))
        check(response.get("id") == request_id and response.get("ok") is True,
              "a success echoes the caller's id verbatim", response)
        allowed = {"id", "ok", "result", "receipt"} | {"generation"}
        check(set(response) <= allowed and "result" in response,
              "a success line is {id, ok, result[, receipt, generation]}", sorted(response))
        check(type(response.get("generation")) is int and response["generation"] == response["result"]["generation"],
              "an owner-bound success carries its registry generation", response)
    response = wire.line("this is not json")
    check(response.get("ok") is False and response.get("id") is None,
          "an unparseable line answers ok:false with id null", response)
    check(response["error"].get("code") == "malformed_request", "an unparseable line is malformed_request", response)
    check(set(response["error"]) == {"code", "message", "details"} and isinstance(response["error"]["details"], dict),
          "the error envelope is exactly {code, message, details} with object details", response)
    wire.ok(p.discover_op)  # the session continues
    response = wire.line(json.dumps({"id": "e-2", "op": p.discover_op, "args": {}, "extra": 1}))
    check(response.get("id") == "e-2" and response.get("ok") is False
          and response["error"].get("code") == "malformed_request",
          "an unknown request field is malformed_request", response)
    response = wire.line(json.dumps({"id": "e-3", "args": {}}))
    check(response.get("ok") is False and response["error"].get("code") == "malformed_request",
          "a request without op is malformed_request", response)
    wire.refused("trial.begin", {}, "unknown_operation", "the removed trial operation")
    error = wire.refused("no.such.operation", {}, "unknown_operation", "an unknown operation")
    check(isinstance(error.get("message"), str) and error["message"], "a refusal carries a message", error)
    response = wire.line(json.dumps({"id": "e-generation", "op": "no.such.operation", "args": {}}))
    check(type(response.get("generation")) is int,
          "an owner-bound refusal carries its registry generation", response)
    _envelope_owner(run)


def _envelope_owner(run):
    """wire v3: the envelope's optional owner names an owner from owner.list."""
    wire, p = run.wire, run.p
    listed = wire.result("owner.list")
    names = [row.get("name") for row in listed.get("owners", [])]
    check(names and all(isinstance(name, str) and name for name in names)
          and (listed.get("default") is None or listed["default"] in names),
          "owner.list answers {owners: [{name, ...}], default}", listed)
    owned, unknown = Wire(run.socket_path, owner=names[0]), Wire(run.socket_path, owner="no-such-owner")
    try:
        check(owned.call(p.discover_op).get("ok") is True, "a request naming a listed owner is served", names)
        error = unknown.refused(p.discover_op, {}, "owner_unknown", "a request naming no listed owner")
        check((error.get("details") or {}).get("owners") == names, "owner_unknown names the live owners", error)
    finally:
        owned.sock.close()
        unknown.sock.close()
    response = wire.line(json.dumps({"id": "e-4", "op": p.discover_op, "args": {}, "owner": 5}))
    check(response.get("ok") is False and response["error"].get("code") == "malformed_request",
          "an owner that is not a string is malformed_request", response)
    response = wire.call("owner.select", {"name": names[0]})
    check(response.get("ok") is False
          and response["error"].get("code") in ("unknown_operation", p.codes["unknown_operation"]),
          "owner.select, which protocol 3 does not have, is an unknown operation", response)


def fence(run):
    p = run.p
    doc = run.doc("fence")
    run.commit(doc, "n-1")
    if p.name == "cardo":
        read = run.wire.ok(p.read_op, {"graph": doc["id"]})
        check(read.get("fence") == p.query_fence(doc),
              "a provider read without a fence returns the fence it read", read)
        run.wire.refused(p.read_op, p.fenced(doc, {}, revision=doc["revision"] - 1),
                         "stale_revision", "a provider read honours an explicit stale fence")
    edits = {"edits": [p.new_edit("n-2")]}
    run.refused_write(doc, p.fenced(doc, edits, revision=doc["revision"] - 1), "stale_revision",
                      "a write at an old revision")
    run.refused_write(doc, p.fenced(doc, edits, revision=doc["revision"] + 1), "stale_revision",
                      "a write at a future revision")
    run.refused_write(doc, p.fenced(doc, edits, session="s-0-0-0"), "stale_session",
                      "a write with a session this document never had")
    run.refused_write(doc, p.fenced(doc, edits, document_id="no-such-document"), "wrong_document",
                      "a write naming another document")
    error = run.refused_write(doc, p.unfenced(doc, edits), "fence_missing",
                      "a write without a session fence (never last-write-wins)")
    check("read" in error["message"] and any(
        v.get("path") == "target.fence" and "graph.query" in v.get("fix", "")
        and "args.target.fence" in v.get("fix", "") for v in error["details"].get("violations", [])),
        "a missing fence explains how to read and send the fence", error)
    run.refused_write(doc, dict(p.fenced(doc, edits), unknown_argument=1), "unknown_argument",
                      "a write with an undeclared argument")
    run.commit(doc, "n-2")


# --- refusal_detail, `docs/cardo-wire-v3.md` §15 ------------------------------------------------------


def _refused(run, doc, edits, claim, code=None):
    """A write of `edits` that must be refused, leaving the document as it was."""
    before = run.state(doc)
    response = run.p.write(run, doc, edits)
    check(response.get("ok") is False and (code is None or response["error"].get("code") == code),
          f"{claim}: refused{' ' + code if code else ''}", response)
    run.unchanged(doc, before, claim)
    return response["error"]


def refusal_shape(run):
    # All classes' refusals are captured, including profile-owned classes.
    run.wire.line("this is not json")
    with Wire.refusal_lock:
        errors = list(Wire.refusal_examples)
    for error in errors:
        violations = _violations(error, "every protocol 3 refusal has the one refusal shape")
        check(all(v.get("fix", "").strip() for v in violations),
              "every protocol 3 refusal carries a nonempty fix sentence", error)


def refusal_details_supported(run):
    errors = {entry["code"] for entry in _discover(run)["errors"]}
    return {"schema_refused", "edit_refused"} <= errors


def refusal_detail(run):
    p, wire = run.p, run.wire
    doc = run.doc("refusal")
    run.commit(doc, "kept")
    catalog = _discover(run)
    kinds = _named(catalog["edit_kinds"])
    keyed, field, fill, domain = p.KEYED
    create_supported = p.create_edit("probe", keyed, {})["kind"] in kinds
    if not create_supported:
        sample = p.new_edit("bad")
        typ = _named(catalog["node_types"])[sample["type"]]
        fields = typ["payload"].get("fields", {})
        field = next((name for name, declaration in fields.items() if declaration.get("kind") == "string"), None)
        check(field is not None, "a declared product edit has a string field for the schema refusal proof", typ)
        bad_schema = copy.deepcopy(sample)
        bad_schema["payload"][field] = 5
        if field in bad_schema.get("key", {}): bad_schema["key"][field] = 5
    else:
        bad_schema = p.create_edit("bad", keyed, dict(fill, **{field:5}))
    # 1. a schema violation names the edit index and field, a schema/ rule
    #    and the expected declaration
    error = _refused(run, doc, [p.new_edit("fine"), bad_schema],
                     "a payload field of the wrong kind", "schema_refused")
    first = _violations(error, "schema_refused")[0]
    check((first["path"] == f"edits[1].payload.{field}" if create_supported else first["path"].endswith(f".{field}")) and first["rule"].startswith("schema/")
          and first["fix"] and "string" in first["fix"],
          "the violation's path names the edit index and field, its rule is schema/*, and its fix names the "
          "expected kind", first)
    # Decode-time schema checking can collect independent edit errors. Core
    # upsert validates the candidate as it applies each edit and stops at
    # the first invalid payload, so prove each supported bad edit separately.
    if create_supported:
        error = _refused(run, doc, [dict(p.new_edit("x"), id=7), p.new_edit("ok"), dict(p.new_edit("y"), id=8)],
                         "two bad edits in one batch")
        paths = [v["path"] for v in _violations(error, "two bad edits")]
        check(paths == ["edits[0].id", "edits[2].id"]
              and all(v["rule"].startswith("schema/") for v in error["details"]["violations"]),
              "both edits' violations are listed, in edit order", error)
    else:
        for node_id in ("x", "y"):
            edit = copy.deepcopy(p.new_edit(node_id))
            edit["payload"][field] = 5
            if field in edit.get("key", {}): edit["key"][field] = 5
            error = _refused(run, doc, [edit], "an invalid payload in a declared product edit", "schema_refused")
            check(all(v["path"].endswith(f".{field}") and v["rule"].startswith("schema/")
                      for v in _violations(error, "a product payload schema refusal")),
                  "the product payload's violation identifies its field and schema rule", error)
    # 3. a stale fence names the fence field and the revision to use
    error = run.refused_write(doc, p.fenced(doc, {"edits": [p.new_edit("late")]}, revision=doc["revision"] + 1),
                              "stale_revision", "a write at a future revision")
    stale = _violations(error, "stale_revision")
    check(len(stale) == 1 and stale[0]["path"] == "target.fence.revision" and stale[0]["rule"] == "stale_revision"
          and str(doc["revision"]) in stale[0]["fix"],
          "stale_revision is one violation at target.fence.revision whose fix names the current revision", error)
    if not create_supported:
        print(f"N/A   {p.name} refusal_detail duplicate create: no create-by-id edit is declared; upsert replaces a held key")
    else:
        # 4. a natural-key conflict names the key and the node holding it
        key = f"k-{os.getpid()}"
        payload = dict(fill, **{field: key})
        upsert = {"kind": "upsert", "type": keyed, "key": {field: key}, "payload": payload}
        held = _write(run, doc, [dict(upsert, domain=domain) if domain else upsert])
        existing = held["receipt"]["created"]
        error = _refused(run, doc, [p.create_edit("dup", keyed, payload)], "a create of a held key",
                         "natural_key_conflict")
        conflict = _violations(error, "natural_key_conflict")[0]
        check(conflict["rule"] == "natural_key_conflict" and len(existing) == 1 and existing[0] in conflict["fix"],
              "natural_key_conflict's fix names the existing node id", {"error": error, "held": existing})
    # 5. a refused activation names the declaration field
    run.wire.call("registry.disable", {"provider": PROBE["provider"]})
    bad = json.loads(json.dumps(PROBE))
    bad["node_types"][0]["hints"] = {"title_field": "no_such_field"}
    error = wire.refused("registry.enable", bad, "activation_refused", "a hint naming an undeclared field")
    check({"path": "node_types[0].hints.title_field", "rule": "hint_field"}
          in [{k: v[k] for k in ("path", "rule")} for v in _violations(error, "activation_refused")],
          "activation_refused's violation paths into the declarations, at the hint field", error)
    # 6. a domain law names the offending node
    law = p.law_batch()
    if law:
        edits, node, rule = law
        error = _refused(run, doc, edits, "a batch breaking the pane law", "edit_rejected")
        violation = _violations(error, "edit_rejected")[0]
        check(violation["path"] == node and violation["rule"] == rule,
              "a pane-law refusal's path is the offending node id and its rule pane_law/<name>", error)
    # 7. a refusal with nothing to say keeps details {}, and v1's classes are
    #    unaffected
    response = wire.line("this is not json")
    _violations(response["error"], "a malformed line carries the one refusal shape")
    for earlier in (envelope, fence):
        earlier(run)
