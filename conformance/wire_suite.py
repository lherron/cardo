#!/usr/bin/env python3
"""The cardo wire conformance suite (T-08877): black-box, stdlib only.

It talks to a running host over its Unix socket, never to an in-process API.
The contract it grades is docs/cardo-wire-v1.md.

    wire_suite.py --target cardo|arris --socket PATH --workdir DIR [--class NAME]

Every assertion class runs against every target. A target's PROFILE (below)
may rename operations and codes and encode the fence its own way; it never
skips a class or loosens an assertion. The only target-specific checks are
the named projection cells in each profile's CELLS. The arris profile is the
one home of the arris projection table: its code map, load-receipt keys,
revision offset and cells are enumerated here and nowhere else.

For arris, DIR must lie inside the serve's --workspace. Exit status is 0
when every class holds and 1 when any class is red.
"""

import argparse
import json
import os
import socket
import sys
import traceback


class Red(Exception):
    """An assertion that does not hold."""


def check(holds, claim, evidence=None):
    if not holds:
        raise Red(f"{claim}; evidence: {json.dumps(evidence, sort_keys=True, default=str)[:900]}")


class Wire:
    """One JSON Lines connection."""

    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(60)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw", encoding="utf-8")
        self.next_id = 0

    def line(self, text):
        self.file.write(text + "\n")
        self.file.flush()
        answer = self.file.readline()
        if not answer:
            raise Red(f"the host closed the connection after {text[:200]!r}")
        return json.loads(answer)

    def call(self, op, args=None):
        self.next_id += 1
        request_id = f"r-{self.next_id}"
        response = self.line(json.dumps({"id": request_id, "op": op, "args": args or {}}))
        check(response.get("id") == request_id, f"{op}: the response echoes the request id", response)
        return response

    def ok(self, op, args=None):
        response = self.call(op, args)
        check(response.get("ok") is True, f"{op} succeeds", response)
        return response

    def refused(self, op, args, code, claim):
        response = self.call(op, args)
        check(response.get("ok") is False, f"{claim}: {op} is refused", response)
        check(response["error"].get("code") == code, f"{claim}: refused {code}", response)
        return response["error"]


# --- profiles -------------------------------------------------------------------


class Profile:
    """What a target names differently. Methods build requests and read
    responses; they assert nothing."""

    def fenced(self, doc, args, session=None, revision=None, document_id=None):
        raise NotImplementedError


class CardoProfile(Profile):
    name = "cardo"
    format = "nonvisual"
    # The wire revision of a created document; the persisted file carries
    # wire - CREATED_REVISION (cardo: equal).
    created_revision = 0
    write_op = "nonvisual.apply_batch"
    discover_op = "registry.discover"
    codes = {
        "unknown_operation": "unknown_declaration",
        "stale_revision": "stale_revision",
        "stale_session": "stale_session",
        "wrong_document": "document_unknown",
        "fence_missing": "target_required",
        "unknown_argument": "input_schema",
        "history_unavailable": "history_unavailable",
        "batch_refused": "node_missing",
        "format_unsupported": "format_unsupported",
    }

    def __init__(self, workdir):
        self.workdir = workdir

    def open(self, wire, document_id):
        path = os.path.join(self.workdir, f"{document_id}.cardo.json")
        result = wire.ok(
            "document.open",
            {"document_id": document_id, "durability": {"mode": "explicit_save", "path": path}},
        )["result"]
        return {"id": document_id, "session": result["session"], "revision": result["revision"]}

    def inspect(self, wire, doc):
        result = wire.ok("document.inspect", {"document_id": doc["id"]})["result"]
        return result["session"], result["revision"], {node["id"] for node in result["nodes"]}

    def fenced(self, doc, args, session=None, revision=None, document_id=None):
        fence = {
            "kind": "whole_document",
            "document_id": document_id or doc["id"],
            "session": session or doc["session"],
            "revision": doc["revision"] if revision is None else revision,
        }
        return dict(args, target={"fence": fence})

    def unfenced(self, doc, args):
        return dict(args, document_id=doc["id"])

    def new_edit(self, node_id):
        return {"kind": "nonvisual.put", "id": node_id, "family": "metric", "value": 1}

    def bad_edit(self):
        return {"kind": "nonvisual.remove", "id": "no-such-node"}

    def committed_revision(self, response):
        return response["receipt"]["revision_after"]

    def receipt_id(self, response):
        return response["receipt"]["receipt_id"]

    def undo(self, wire, doc, redo=False):
        return wire.call("document.redo" if redo else "document.undo", self.fenced(doc, {}))

    def discovered(self, wire):
        entries = wire.ok(self.discover_op)["result"]
        return [(entry["name"], entry["input"]) for entry in entries]

    def save(self, wire, doc, path):
        wire.ok("document.save", {"document_id": doc["id"], "path": path})

    def load(self, wire, doc, path):
        wire.ok("document.close", {"document_id": doc["id"]})
        result = wire.ok(
            "document.open",
            {"document_id": doc["id"], "source": path, "durability": {"mode": "explicit_save"}},
        )["result"]
        return result["session"], result["revision"]

    def load_foreign(self, wire, doc, path, file_document_id):
        return wire.call(
            "document.open",
            {"document_id": file_document_id, "source": path, "durability": {"mode": "explicit_save"}},
        )

    NVEXT = {
        "provider": "nvext",
        "version": "1",
        "node_types": [{
            "name": "nvext.stamp", "schema_version": 1, "root": True, "validate": False,
            "payload": {"kind": "object", "fields": {"count": {"kind": "integer", "minimum": 0.0}},
                        "required": ["count"]},
        }],
        "operations": [{
            "name": "nvext.stamp",
            "input": {"kind": "object", "required": ["id"], "fields": {
                "id": {"kind": "string", "nonblank": True}, "pause": {"kind": "boolean"}}},
            "output": {"kind": "object", "fields": {"count": {"kind": "integer", "minimum": 0.0}},
                       "required": ["count"]},
        }],
    }

    def provider_declared(self, wire):
        return any(name == "nvext.stamp" for name, _ in self.discovered(wire))

    def provider_off(self, wire):
        return wire.ok("registry.disable", {"provider": "nvext"})["result"]["generation"]

    def provider_on(self, wire):
        return wire.ok("registry.enable", self.NVEXT)["result"]["generation"]

    def trial_begin(self, wire, doc, edits):
        return wire.ok("trial.begin", self.fenced(doc, {"edits": edits}))["result"]["trial_id"]

    def trial_apply(self, wire, doc, trial_id):
        return wire.call("trial.apply", self.fenced(doc, {"trial_id": trial_id}))

    def trial_discard(self, wire, doc, trial_id):
        wire.ok("trial.discard", self.fenced(doc, {"trial_id": trial_id}))

    CELLS = ["cardo_restages_a_moved_trial"]


class ArrisProfile(Profile):
    name = "arris"
    format = "arris"
    # Wire = core + 1: a created document is wire revision 1 and core 0, and
    # the saved file carries the core revision (arris-kernel-arris-domain
    # src/revision.rs).
    created_revision = 1
    write_op = "mutation.apply_batch"
    discover_op = "discovery.operations"
    # cardo guard rule -> arris legacy code.
    codes = {
        "unknown_operation": "unknown_operation",
        "stale_revision": "revision_conflict",
        "stale_session": "session_mismatch",
        "wrong_document": "document_not_active",
        "fence_missing": "session_mismatch",
        "unknown_argument": "invalid_argument",
        "history_unavailable": "history_unavailable",
        "batch_refused": "edit_rejected",
        "format_unsupported": "invalid_argument",
    }
    # Every load receipt carries these, zero or empty when the document has none.
    LOAD_RECEIPT_KEYS = ["edge_count", "edges", "unavailable_edge_requirements", "surface_count", "surfaces"]
    PROVIDER = "arris.architecture"
    PROVIDER_TYPE = "architecture.component"

    def __init__(self, workdir):
        self.workdir = workdir

    def open(self, wire, document_id):
        result = wire.ok("document.create", {"document_id": document_id, "page": {"width": 100, "height": 100}})["result"]
        return {"id": document_id, "session": result["session_token"], "revision": result["revision"]}

    def inspect(self, wire, doc):
        result = wire.ok("document.inspect", {"document_id": doc["id"]})["result"]
        ids = {group["group_id"] for group in result.get("groups", [])}
        ids |= {obj["object_id"] for obj in result["objects"]}
        return result["session_token"], result["revision"], ids

    def fenced(self, doc, args, session=None, revision=None, document_id=None):
        return dict(
            args,
            document_id=document_id or doc["id"],
            session_token=session or doc["session"],
            expected_revision=doc["revision"] if revision is None else revision,
        )

    def unfenced(self, doc, args):
        return dict(args, document_id=doc["id"], expected_revision=doc["revision"])

    def new_edit(self, node_id):
        return {"kind": "create_group", "group_id": node_id, "display_name": node_id}

    def bad_edit(self):
        return {"kind": "create_group", "group_id": "orphan", "display_name": "orphan", "parent_group": "no-such-group"}

    def committed_revision(self, response):
        return response["result"]["revision"]

    def receipt_id(self, response):
        return response["result"]["receipt_id"]

    def undo(self, wire, doc, redo=False):
        return wire.call("history.redo" if redo else "history.undo", self.fenced(doc, {}))

    def discovered(self, wire):
        entries = wire.ok(self.discover_op)["result"]["operations"]
        return [(entry["name"], entry["args"]) for entry in entries]

    def save(self, wire, doc, path):
        wire.ok("document.save", {"document_id": doc["id"], "path": path})

    def load(self, wire, doc, path):
        result = wire.ok("document.load", {"path": path})["result"]
        return result["session_token"], result["revision"]

    def load_foreign(self, wire, doc, path, file_document_id):
        return wire.call("document.load", {"path": path})

    def provider_declared(self, wire):
        types = wire.ok("discovery.list_types")["result"]["types"]
        return any(entry["type"] == self.PROVIDER_TYPE for entry in types)

    def provider_directory(self, wire):
        providers = wire.ok("provider.inspect")["result"]["providers"]
        return next(p["directory"] for p in providers if p["identity"] == self.PROVIDER)

    def provider_off(self, wire):
        self.directory = self.provider_directory(wire)
        return wire.ok("provider.disable", {"identity": self.PROVIDER})["result"]["epoch"]

    def provider_on(self, wire):
        return wire.ok("provider.enable", {"directory": self.directory})["result"]["epoch"]

    def trial_begin(self, wire, doc, edits):
        return wire.ok("trial.begin", self.fenced(doc, {"edits": edits}))["result"]["trial_id"]

    def trial_apply(self, wire, doc, trial_id):
        return wire.call("trial.apply", {"trial_id": trial_id})

    def trial_discard(self, wire, doc, trial_id):
        wire.ok("trial.discard", {"trial_id": trial_id})

    @staticmethod
    def surface(surface_id, owner):
        return {"kind": "create_surface", "surface": {
            "surface_id": surface_id, "display_name": surface_id,
            "placement": {"owner": owner, "order": 0, "transform": {"translate": [0, 0]}},
            "contour": [{"op": "move", "to": [0, 0]}, {"op": "line", "to": [10, 0]},
                        {"op": "line", "to": [10, 10]}, {"op": "close"}],
            "paints": [{"paint": "solid", "colour": "#ffffff"}],
        }}

    CELLS = [
        "arris_refuses_a_moved_trial",
        "arris_wire_is_core_plus_one",
        "arris_load_receipt_shape_is_fixed",
        "arris_refuses_a_cross_kind_duplicate_id_with_a_fix",
        "arris_load_refuses_missing_parent_group",
        "arris_load_refuses_unknown_owner",
        "arris_load_refuses_native_invalid",
        "arris_load_refuses_envelope_version_unsupported",
    ]


# --- shared steps ------------------------------------------------------------------


class Run:
    def __init__(self, wire, profile, workdir):
        self.wire, self.p, self.workdir = wire, profile, workdir
        self.count = 0

    def doc(self, stem):
        self.count += 1
        return self.p.open(self.wire, f"{self.p.name}-{stem}-{os.getpid()}-{self.count}")

    def state(self, doc):
        return self.p.inspect(self.wire, doc)

    def commit(self, doc, *node_ids):
        before = doc["revision"]
        response = self.wire.call(
            self.p.write_op, self.p.fenced(doc, {"edits": [self.p.new_edit(i) for i in node_ids]})
        )
        check(response.get("ok") is True, "a fenced write at the current revision commits", response)
        doc["revision"] = self.p.committed_revision(response)
        check(doc["revision"] == before + 1, "a commit advances the revision by exactly one",
              {"before": before, "after": doc["revision"]})
        return response

    def unchanged(self, doc, before, claim):
        after = self.state(doc)
        check(after == before, f"{claim}: nothing changed (session, revision, nodes)",
              {"before": [before[0], before[1], sorted(before[2])], "after": [after[0], after[1], sorted(after[2])]})

    def refused_write(self, doc, args, code, claim):
        before = self.state(doc)
        error = self.wire.refused(self.p.write_op, args, self.p.codes[code], claim)
        self.unchanged(doc, before, claim)
        return error

    def path(self, name):
        return os.path.join(self.workdir, name)


# --- assertion classes -----------------------------------------------------------


def envelope(run):
    wire, p = run.wire, run.p
    for request_id in ["e-1", 7]:
        response = wire.line(json.dumps({"id": request_id, "op": p.discover_op, "args": {}}))
        check(response.get("id") == request_id and response.get("ok") is True,
              "a success echoes the caller's id verbatim", response)
        check(set(response) <= {"id", "ok", "result", "receipt"} and "result" in response,
              "a success line is {id, ok, result[, receipt]}", sorted(response))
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
    error = wire.refused("no.such.operation", {}, p.codes["unknown_operation"], "an unknown operation")
    check(isinstance(error.get("message"), str) and error["message"], "a refusal carries a message", error)


def discovery(run):
    entries = run.p.discovered(run.wire)
    names = [name for name, _ in entries]
    check(all(isinstance(name, str) and name for name in names), "every discovered operation has a name", names)
    check(len(names) == len(set(names)), "discovery names each operation once", names)
    schema = dict(entries).get(run.p.write_op)
    check(isinstance(schema, (dict, str)) and schema, "the write operation is discoverable with its input declaration",
          {"write_op": run.p.write_op, "names": names})


def fence(run):
    p = run.p
    doc = run.doc("fence")
    run.commit(doc, "n-1")
    edits = {"edits": [p.new_edit("n-2")]}
    run.refused_write(doc, p.fenced(doc, edits, revision=doc["revision"] - 1), "stale_revision",
                      "a write at an old revision")
    run.refused_write(doc, p.fenced(doc, edits, revision=doc["revision"] + 1), "stale_revision",
                      "a write at a future revision")
    run.refused_write(doc, p.fenced(doc, edits, session="s-0-0-0"), "stale_session",
                      "a write with a session this document never had")
    run.refused_write(doc, p.fenced(doc, edits, document_id="no-such-document"), "wrong_document",
                      "a write naming another document")
    run.refused_write(doc, p.unfenced(doc, edits), "fence_missing",
                      "a write without a session fence (never last-write-wins)")
    run.refused_write(doc, dict(p.fenced(doc, edits), unknown_argument=1), "unknown_argument",
                      "a write with an undeclared argument")
    run.commit(doc, "n-2")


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


def _history(p, doc, redo=False):
    op = {("cardo", False): "document.undo", ("cardo", True): "document.redo",
          ("arris", False): "history.undo", ("arris", True): "history.redo"}[(p.name, redo)]
    return op, p.fenced(doc, {})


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
    check(node_ids == sorted(node_ids) and ids <= set(node_ids), "nodes are saved in id order, every authored node included",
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


def trial(run):
    p = run.p
    doc = run.doc("trial")
    run.commit(doc, "base")
    before = run.state(doc)
    discarded = p.trial_begin(run.wire, doc, [p.new_edit("never")])
    run.unchanged(doc, before, "a trial begin")
    p.trial_discard(run.wire, doc, discarded)
    run.unchanged(doc, before, "a trial discard")
    trial_id = p.trial_begin(run.wire, doc, [p.new_edit("tried")])
    response = p.trial_apply(run.wire, doc, trial_id)
    check(response.get("ok") is True, "a trial applies at its base revision", response)
    after = p.committed_revision(response)
    check(after == doc["revision"] + 1 and "tried" in run.state(doc)[2], "an applied trial commits one revision",
          {"before": doc["revision"], "after": after})


CLASSES = [envelope, discovery, fence, revision, atomicity, persistence, generation, trial]


# --- projection cells -----------------------------------------------------------


def cardo_restages_a_moved_trial(run):
    p = run.p
    doc = run.doc("moved")
    trial_id = p.trial_begin(run.wire, doc, [p.new_edit("from-trial")])
    run.commit(doc, "unrelated")
    response = p.trial_apply(run.wire, doc, trial_id)
    check(response.get("ok") is True and response["receipt"].get("rebased") is True,
          "cardo re-stages a trial whose document moved (receipt rebased: true)", response)
    check({"from-trial", "unrelated"} <= run.state(doc)[2], "the re-staged trial keeps the unrelated commit",
          sorted(run.state(doc)[2]))


def arris_refuses_a_moved_trial(run):
    p = run.p
    doc = run.doc("moved")
    trial_id = p.trial_begin(run.wire, doc, [p.new_edit("from-trial")])
    run.commit(doc, "unrelated")
    before = run.state(doc)
    response = p.trial_apply(run.wire, doc, trial_id)
    check(response.get("ok") is False and response["error"]["code"] == p.codes["stale_revision"],
          "arris refuses a trial whose document moved", response)
    run.unchanged(doc, before, "a refused moved trial")
    check("unrelated" in before[2] and "from-trial" not in before[2], "the unrelated commit stands", sorted(before[2]))


def arris_wire_is_core_plus_one(run):
    p = run.p
    doc = run.doc("offset")
    run.commit(doc, "x")
    path = run.path(f"{doc['id']}.json")
    p.save(run.wire, doc, path)
    with open(path) as handle:
        saved = json.load(handle)
    check(doc["revision"] == 2 and saved["revision"] == 1, "wire revision 2 is saved as core revision 1",
          {"wire": doc["revision"], "file": saved["revision"]})


def _arris_native(run, stem):
    """A saved native with a group and a surface, for load cells."""
    p = run.p
    doc = run.doc(stem)
    response = run.wire.call(p.write_op, p.fenced(doc, {"edits": [p.new_edit("g-1"), p.surface("s-1", "page-1")]}))
    check(response.get("ok") is True, "the load-cell native is authored", response)
    doc["revision"] += 1
    path = run.path(f"{doc['id']}.json")
    p.save(run.wire, doc, path)
    with open(path) as handle:
        return doc, json.load(handle)


def _arris_load_refusal(run, stem, mutate):
    doc, native = _arris_native(run, stem)
    mutate(native)
    path = run.path(f"{doc['id']}-bad.json")
    with open(path, "w") as handle:
        json.dump(native, handle)
    before = run.state(doc)
    response = run.wire.call("document.load", {"path": path})
    run.unchanged(doc, before, f"a refused load ({stem})")
    return response


def _node(native, node_id):
    return next(node for node in native["nodes"] if node["id"] == node_id)


def arris_load_receipt_shape_is_fixed(run):
    doc = run.doc("receipt")
    path = run.path(f"{doc['id']}.json")
    run.p.save(run.wire, doc, path)
    result = run.wire.ok("document.load", {"path": path})["result"]
    missing = [key for key in ArrisProfile.LOAD_RECEIPT_KEYS if key not in result]
    check(not missing, "an empty document's load receipt still reports edges and surfaces", missing)
    check(result["edge_count"] == 0 and result["edges"] == [] and result["surface_count"] == 0
          and result["surfaces"] == [] and result["unavailable_edge_requirements"] == [],
          "they are zero and empty", {key: result[key] for key in ArrisProfile.LOAD_RECEIPT_KEYS})


def arris_refuses_a_cross_kind_duplicate_id_with_a_fix(run):
    p = run.p
    doc = run.doc("namespace")
    edits = [p.new_edit("same"), {"kind": "create_style", "style": {
        "style_id": "same", "display_name": "Same", "kind": "colour", "value": {"colour": "#ffffff"}}}]
    error = run.refused_write(doc, p.fenced(doc, {"edits": edits}), "batch_refused", "a group and a style sharing an id")
    check(error["details"].get("reason") == "duplicate_node_id" and error["details"].get("detail", {}).get("fix"),
          "the refusal is duplicate_node_id with a fix", error)


def arris_load_refuses_missing_parent_group(run):
    def mutate(native):
        _node(native, "s-1")["hierarchies"]["group"]["parent"] = "no-such-group"
    response = _arris_load_refusal(run, "parent", mutate)
    check(response.get("ok") is False and response["error"]["code"] == "edit_rejected"
          and response["error"]["details"].get("reason") == "missing_parent_group",
          "membership naming a group the file lacks refuses edit_rejected/missing_parent_group", response)


def arris_load_refuses_unknown_owner(run):
    def mutate(native):
        _node(native, "s-1")["hierarchies"]["owner"]["parent"] = "no-such-owner"
    response = _arris_load_refusal(run, "owner", mutate)
    check(response.get("ok") is False and response["error"]["code"] == "edit_rejected"
          and response["error"]["details"].get("reason") == "unknown_owner",
          "a placement owner the file lacks refuses edit_rejected/unknown_owner", response)


def arris_load_refuses_native_invalid(run):
    def mutate(native):
        native["nodes"].append(dict(_node(native, "g-1")))
    response = _arris_load_refusal(run, "duplicate", mutate)
    check(response.get("ok") is False and response["error"]["code"] == "invalid_argument"
          and response["error"]["details"].get("reason") == "native_invalid",
          "a duplicate node id in the file refuses invalid_argument/native_invalid", response)


def arris_load_refuses_envelope_version_unsupported(run):
    def mutate(native):
        native["format"], native["format_version"] = "arris.prototype.document", 10
    response = _arris_load_refusal(run, "legacy", mutate)
    error = response.get("error") or {}
    detail = error.get("details", {}).get("detail", {})
    check(response.get("ok") is False and error.get("code") == "invalid_argument"
          and error["details"].get("reason") == "envelope_version_unsupported",
          "a pre-cardo native refuses invalid_argument/envelope_version_unsupported", response)
    check(detail.get("found_format") == "arris.prototype.document" and detail.get("found_version") == 10
          and detail.get("fix"), "the detail names found_format, found_version and a fix", detail)


# --- driver ----------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", choices=["cardo", "arris"], required=True)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--class", dest="only", action="append", help="run only this class or cell (repeatable)")
    args = parser.parse_args()
    os.makedirs(args.workdir, exist_ok=True)
    workdir = os.path.realpath(args.workdir)
    profile = (CardoProfile if args.target == "cardo" else ArrisProfile)(workdir)
    checks = [(f.__name__, f) for f in CLASSES] + [(name, globals()[name]) for name in profile.CELLS]
    red = 0
    for name, run_check in checks:
        if args.only and name not in args.only:
            continue
        wire = Wire(args.socket)
        try:
            run_check(Run(wire, profile, workdir))
            print(f"GREEN {args.target} {name}")
        except Red as failure:
            red += 1
            print(f"RED   {args.target} {name}: {failure}")
        except Exception:  # a crash in the suite or a malformed answer is red too
            red += 1
            print(f"RED   {args.target} {name}: {traceback.format_exc(limit=3).strip()}")
        finally:
            wire.sock.close()
    ran = sum(1 for name, _ in checks if not args.only or name in args.only)
    print(f"{args.target}: {ran - red}/{ran} green")
    return 1 if red else 0


if __name__ == "__main__":
    sys.exit(main())
