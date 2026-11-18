#!/usr/bin/env python3
"""The cardo wire conformance suite (T-08877): black-box, stdlib only.

It talks to a running host over its Unix socket, never to an in-process API.
The contract it grades is docs/cardo-wire-v1.md.

    wire_suite.py --target cardo|cardo-ui|arris --socket PATH --workdir DIR [--class NAME]
    wire_suite.py --target foundry --fixture FILE --socket PATH --workdir DIR
    wire_suite.py --target aspd --workdir DIR [--aspd-release DIR]
    wire_suite.py --target praesidium --workdir DIR [--socket PATH]
    wire_suite.py ... --prove-red [--log-dir DIR]
    wire_suite.py --target cardo|cardo-ui --protocol 3 ...

--protocol 3 grades docs/cardo-wire-v3.md against a host serving protocol 3
(`serve ... --protocol 3`): requests are built and replies read in its names
(Vocab, below), the hosts the suite serves itself get `--protocol 3`, and the
`owners` class grades per-request owner addressing. Protocol 2 is the
default and is graded exactly as before.

praesidium grades the installed max3 projection read-only (P-00919, T-12361),
including attach descriptors without executing their argv. It starts no host.
See praesidium_live.py and the dated ecosystem contract coverage amendment.
aspd serves raspd (agent-spaces' aspd front door) from an ASP release
over a fake Bun aspd (aspd_fake.py); without a release carrying raspd it skips.

A profile's WIRE (1 or 2) says which discovery shape it speaks; the wire v2
checks (docs/cardo-wire-v2.md) grade only where WIRE == 2. --prove-red runs
each RED_CLASSES class through break_proxy.py --mode <class> in front of the
socket, requires it red, and writes <class>.red.log into --log-dir.

The praesidium target is a separate focused live suite, with its coverage
limits listed in praesidium_live.py. On served targets, every assertion class
runs against every target. A target's PROFILE (below)
may rename operations and codes and encode the fence its own way; it never
skips a class or loosens an assertion. The only target-specific checks are
the named projection cells in each profile's CELLS. One exception is derived,
never declared: a kernel whose discovery declares no client write op (no
non-cardo command op with effect write and fences_on document) reports
fence, revision, atomicity and persistence as N/A (wire v2 §0 ruling,
T-10998), counted apart from green and red; likewise node_verbs where it
declares no edits: generic type, and resources where it declares no
attachable type (wire v2 §18). One declared exception stands beside it: the
aspd profile's query and replay, which need the suite's own rows, and raspd's
document holds only what raspd observed (AspdProfile names the reason, and
its aspd_projection cell grades those reads over raspd's rows; agent-spaces
T-11835, by the campaign owner's ruling). The arris profile is the
one home of the arris projection table: its code map, load-receipt keys,
revision offset and cells are enumerated here and nowhere else.

For arris, DIR must lie inside the serve's --workspace. Exit status is 0
when every class holds and 1 when any class is red.
"""

import argparse
import contextlib
import copy
import itertools
import json
import os
import re
import select
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import uuid

import aspd_fake
import harness
import praesidium_live
from attribution import identify
from harness import Red, check, wait_for

REPO = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))

ATTRIBUTION = identify("cardo-wire-suite", "cardo-wire-suite")


PROTOCOL_MINOR = 7

class Vocab:
    """The names the wire speaks on the protocol the suite grades. On
    protocol 2 every name is cardo-wire-v2.md's; on protocol 3 it is
    cardo-wire-v3.md's (`graph` for `document`). The suite builds requests and
    reads replies through these names, so a kernel graded on 3 is graded on
    3's spelling. Set once, in main, before any class runs."""

    OPS = ("open", "close", "save", "inspect", "query", "undo", "redo")
    CODES = {"document_unknown": "graph_unknown", "document_open": "graph_open",
             "document_id_mismatch": "graph_name_mismatch", "document_mismatch": "graph_mismatch",
             "document_id_required": "graph_required", "cross_document_batch": "cross_graph_batch",
             "document_not_open": "graph_not_open"}
    KINDS = {"document.opened": "graph.opened", "document.closed": "graph.closed",
             "document.replaced": "graph.replaced", "document.bootstrapping": "graph.bootstrapping"}

    def __init__(self):
        self.set(2)

    def set(self, protocol):
        self.protocol = protocol
        v3 = protocol == 3
        self.G = "graph" if v3 else "document_id"        # the address field
        self.GS = "graphs" if v3 else "documents"        # subscribe filter, resync key
        self.WHOLE = "whole_graph" if v3 else "whole_document"
        self.DOC = "graph" if v3 else "document"         # fences_on, ring.per
        self.READBACK = "readback" if v3 else "document"  # an event body's readback

    @property
    def v3(self):
        return self.protocol == 3

    def op(self, name):
        family, _, verb = name.partition(".")
        return f"graph.{verb}" if self.v3 and family == "document" and verb in self.OPS else name

    def code(self, code):
        return self.CODES.get(code, code) if self.v3 else code

    def kind(self, kind):
        return self.KINDS.get(kind, kind) if self.v3 else kind

    def host_flags(self, argv):
        """What a host the suite serves needs to speak this protocol. A
        protocol 3 host is a cardo-app App: cardo-proof selects it with
        --protocol 3, and each gets a root of its own beside its socket
        (T-13538)."""
        if not self.v3:
            return []
        flags = ["--protocol", "3"] if "serve" in argv else []
        socket_path = argv[argv.index("--socket") + 1]
        return flags + ["--root", os.path.join(os.path.dirname(socket_path), "root")]


V = Vocab()


class Wire(harness.Wire):
    attribution = ATTRIBUTION
    refusal_examples = []
    refusal_lock = threading.Lock()

    @classmethod
    def observe(cls, response):
        super().observe(response)
        if V.v3 and isinstance(response, dict) and response.get("ok") is False:
            with Wire.refusal_lock:
                Wire.refusal_examples.append(copy.deepcopy(response.get("error")))
        return response

    def __init__(self, path, timeout=60, owner=None):
        super().__init__(path, timeout)
        # Protocol 3 names the owner on every request (wire v3 §owners).
        self.owner = owner
        self.graph_modes = {}

    def call(self, op, args=None):
        response = super().call(op, args)
        if V.v3 and op == "graph.open" and response.get("ok"):
            self.graph_modes[(args or {}).get("graph")] = dict(args or {})
        return response

    def line(self, text):
        if self.owner is not None:
            try:
                value = json.loads(text)
            except ValueError:
                value = None
            if isinstance(value, dict) and "owner" not in value:
                text = json.dumps({**value, "owner": self.owner})
        return super().line(text)


# --- shared profile seams (cardo.wire-shared-profiles-v1, T-13681) -----------------

# A product row's finite observation window: the held join's existing
# allowance (_held). It is a harness limit, never a native settlement,
# cleanup or rollback latency guarantee.
HARNESS_OBSERVE_S = 30

# Rows a reviewed product contract obliges beyond the discovery minimum
# (T-13681 normative revision 1 §3). A case's contract_rows may add to
# these; omitting them cannot erase them.
REVIEWED_ROWS = {"publication.add_page": frozenset({"I3.ordinary"}),
                 "svg.replace_commit": frozenset({"I4o"})}
CONTRACT_ROWS = frozenset({"I3.ordinary", "I4o"})


class MissingHook(Red):
    """A profile lacks a capability a declared behavior needs: red, never N/A."""

    def __init__(self, owner, hook, why):
        super().__init__(f"missing hook: {type(owner).__name__}.{hook}: {why}")


class _NotApplicable(Exception):
    """A planned row that discovery explicitly makes inapplicable (H4c on
    long: false). Caught by its row; never a profile choice."""


class Report:
    """One grade's evidence: hosts, required classes, planned rows and
    outcomes. The caller of grade() owns it; it is thread-safe, and there is
    no module state, so concurrent grades keep their evidence apart."""

    def __init__(self, echo=True):
        self._lock = threading.Lock()
        self.echo = echo  # print ROW lines (grade's job buffers keep them per class)
        self.target = None
        self._hosts, self._classes, self._planned, self._rows, self._required = {}, {}, {}, [], []
        self._failures = []  # grade-level setup, discovery or assignment failures

    def host(self, label, **fields):
        with self._lock:
            self._hosts.setdefault(label, {}).update(copy.deepcopy(fields))

    def host_record(self, label):
        with self._lock:
            return copy.deepcopy(self._hosts.get(label))

    def require(self, name):
        with self._lock:
            if name not in self._required:
                self._required.append(name)

    def plan(self, cls, rows):
        with self._lock:
            self._planned[cls] = list(rows)

    def record(self, row):
        with self._lock:
            self._rows.append(copy.deepcopy(row))
        if self.echo:
            print(f"ROW   {row['status']} {self.target} {row['class']}/{row['row']} "
                  f"[{row['attribution']} {row['host']} {row['operation']}]", flush=True)

    def fail(self, stage, failure):
        """A failure outside any class: a red entry, never an empty report."""
        with self._lock:
            self._failures.append({"stage": stage, "failure": failure})

    def outcome(self, cls, status, host, failure=None):
        with self._lock:
            self._classes[cls] = {"status": status, "host": host, "failure": failure}

    def as_dict(self):
        """A stable copy, with the aggregate verdicts."""
        with self._lock:
            hosts, classes = copy.deepcopy(self._hosts), copy.deepcopy(self._classes)
            planned, rows, required = copy.deepcopy(self._planned), copy.deepcopy(self._rows), list(self._required)
            failures = copy.deepcopy(self._failures)
        ran = {name for name, c in classes.items() if c["status"] in ("green", "red")}
        complete = not failures and all(name in ran for name in required)
        failing = [r for r in rows if r["status"] in ("red", "not_reached")]
        aggregate = complete and not failing and all(c["status"] != "red" for c in classes.values())

        def normal(label):
            return (hosts.get(label) or {}).get("normal_release") is True
        normal_release = (aggregate and all(normal(classes[name]["host"]) for name in ran)
                          and all(normal(r["host"]) for r in rows if r["attribution"] != "neutral"))
        return {"target": self.target, "hosts": hosts, "required": required, "planned": planned,
                "classes": classes, "rows": rows, "failures": failures, "complete": complete,
                "aggregate_pass": aggregate, "normal_release_pass": normal_release}


class Plan:
    """A class's required rows, fixed before it runs. Every planned row ends
    green, red, n/a or not_reached; an earlier failure never drops one."""

    def __init__(self, run, cls, rows):
        self.run, self.cls = run, cls
        self.rows = {row: {"operation": None, "kind": None, "attribution": "product", "host": None, **meta}
                     for row, meta in rows}
        self.status = {}
        run.report.plan(cls, list(self.rows))

    def meta(self, row, **fields):
        self.rows[row].update(fields)

    def green(self, row):
        return self.status.get(row) == "green"

    @contextlib.contextmanager
    def row(self, row, claim):
        if row not in self.rows or row in self.status:
            raise RuntimeError(f"{self.cls}: row {row} is unplanned or repeated")
        observed = {}
        try:
            yield observed
        except _NotApplicable as reason:
            self._emit(row, "n/a", claim, str(reason), observed)
            return
        except BaseException as error:
            failure = str(error) if isinstance(error, Red) else traceback.format_exc(limit=3).strip()
            self._emit(row, "red", claim, failure, observed)
            raise
        self._emit(row, "green", claim, None, observed)

    def na(self, row, reason):
        self._emit(row, "n/a", reason, None, {})

    def close(self):
        for row in self.rows:
            if row not in self.status:
                self._emit(row, "not_reached", None, "an earlier planned row failed", {})

    def _emit(self, row, status, claim, failure, observed):
        self.status[row] = status
        meta = self.rows[row]
        self.run.report.record({
            "class": self.cls, "row": row, "attribution": meta["attribution"], "operation": meta["operation"],
            "kind": meta["kind"], "host": meta["host"] or self.run.host, "status": status, "claim": claim,
            "failure": failure, "observed": observed})


class HostAssignment:
    """An already started, separately labelled host. A labelled host never
    establishes normal-release passage; the suite builds and starts none."""

    def __init__(self, label, socket_path):
        self.label, self.socket = label, socket_path


class Held:
    """One actual held call: its request, when it was sent, and what its
    hold point reported."""

    def __init__(self, op, args, sent):
        self.op, self.args, self.sent, self.evidence = op, args, sent, None


class HeldFixture:
    """A supported way to hold one actual call of a declared held operation.
    It builds requests and observes hold points; it asserts nothing."""

    attribution = "product"
    host_label = None  # the labelled host its hold point needs; None is the graded host

    def operations(self):
        """Every operation that must declare holds: true."""
        raise MissingHook(self, "operations", "the held set")

    def operation(self):
        """The one operation the held rows send."""
        raise MissingHook(self, "operation", "the held operation")

    def prepare(self, run, wire, stem):
        """Args for one fresh held call; setup on wire is synchronous."""
        raise MissingHook(self, "prepare", "a held request")

    def reached(self, run, held, timeout=10):
        """Block until the actual hold point; answer its evidence."""
        raise MissingHook(self, "reached", "an actual hold point")

    def release(self, run, held, not_before=None):
        """Let the held call finish, no sooner than not_before (monotonic)."""
        raise MissingHook(self, "release", "a release of the hold point")

    def cleaned(self, run, held):
        """One observation after cancellation: {"ready": bool, "observations": {...}}."""
        raise MissingHook(self, "cleaned", "cleanup observations after cancellation")

    def restore(self, run):
        """Leave the fixture usable after a cancellation row."""
        raise MissingHook(self, "restore", "fixture restore after cancellation")


class KeyedCase:
    """One declared keyed operation's requests and effect observables. It
    builds and reads; the suite asserts. landed() is the case's explicit
    mapping from its effect snapshots to a count (-1: inconsistent)."""

    attribution = "product"
    host_label = None
    kind = "service"  # report label: worker | long | service | writer
    operation = None
    declaration = None  # the reviewed {"field", "horizon_s"}
    contract_rows = frozenset()  # rows the product contract adds (CONTRACT_ROWS)

    def call(self, run, stem, key=None, hold=None):
        """Args at the current state; key None mints one at the declared field.
        hold: None must not pause; seconds asks for a held call (the reference
        holds that long; a release-driven product pauses until release())."""
        raise MissingHook(self, "call", "a keyed request")

    def effects(self, run, stem):
        raise MissingHook(self, "effects", "an effect snapshot")

    def landed(self, run, before, after):
        raise MissingHook(self, "landed", "an effect count between snapshots")

    def drift(self, run, stem):
        raise MissingHook(self, "drift", "a landing left the request unchanged; a visible state drift is required")

    def ordinary_refusal(self, run, stem, key):
        raise MissingHook(self, "ordinary_refusal", "the reviewed contract requires ordinary-refusal release")

    def hold(self, run, args):
        raise MissingHook(self, "hold", "discovery declares the operation holds")

    def release(self, run, held):
        raise MissingHook(self, "release", "discovery declares the operation holds")

    def cutoff(self, run):
        raise MissingHook(self, "cutoff", "discovery declares the operation holds")

    def finish(self, run):
        """Release any call the case held to build its requests:
        [{"operation", "args", "response"}]."""
        return []


def _on_host(run, adapter):
    check((adapter.host_label or "graded") == run.host,
          f"the fixture runs on its labelled host {adapter.host_label or 'graded'}",
          {"fixture": type(adapter).__name__, "host": run.host})


# --- profiles -------------------------------------------------------------------


class Profile:
    """What a target names differently. Methods build requests and read
    responses; they assert nothing."""

    def carries(self, node, replacement):
        """Whether the committed `node` shows what the later call's edit
        `replacement` wrote (the batch class). A product whose edit does not
        hold its new value under `payload` overrides this."""
        return node.get("payload") == replacement["payload"]

    def query_fence(self, doc):
        return {**({"kind": V.WHOLE} if V.v3 else {}),
                V.G: doc["id"], "session": doc["session"], "revision": doc["revision"]}

    def write_at_read_fence(self, run, doc, fence, edits):
        return run.wire.call(self.write_op, dict(edits=edits, target={"fence": fence if V.v3 else dict(kind=V.WHOLE, **fence)}))

    def fence_revision(self, fence):
        return fence["revision"]

    def session_field(self):
        return "session"

    def reset_session(self, wire, doc):
        wire.ok(V.op("document.close"), {V.G: doc["id"]})
        return None

    def builtin_operations(self):
        return {name: (name, "cardo", fences, effect) for name, (fences, effect) in built_ins().items()}

    def discovery_lifecycle(self, run):
        _discovery_probe(run)

    def fenced(self, doc, args, session=None, revision=None, document_id=None):
        raise NotImplementedError

    def setup(self, wire):
        """Once, before the classes run."""

    def write(self, run, doc, edits, args=None):
        """One write of `edits` to `doc`; answers the write's response line."""
        return run.wire.call(self.write_op, args or self.fenced(doc, {"edits": edits}))

    def pipeline(self, run, doc, head, commits):
        """`commits` writes re-putting one node, sent without waiting for the
        replies; answers the refused replies."""
        writer = Wire(run.socket_path)
        refused = []

        def replies():
            for _ in range(commits):
                answer = Wire.observe(json.loads(writer.file.readline()))
                if not answer.get("ok"):
                    refused.append(answer)
        reader = threading.Thread(target=replies)
        reader.start()
        for i in range(commits):
            edit = self.put_edit("o", self.query_types["ledger"], {"name": "o"})
            args = self.fenced(dict(head, revision=head["revision"] + i), {"edits": [edit]})
            writer.file.write(json.dumps({**ATTRIBUTION, "id": f"o-{i}", "op": self.write_op, "args": args}) + "\n")
        writer.file.flush()
        reader.join()
        writer.sock.close()
        return refused

    def logical(self, row):
        """The suite's node id for a row; None for a target's bookkeeping row."""
        return row["id"]

    # The query class's refusal of a fence on document.query. cardo's fence is
    # `args.target`, refused invalid_target; a profile whose fence rides as
    # flat arguments names the code its unknown keys draw instead.
    QUERY_FENCE_REFUSAL = "invalid_target"
    # The restart class (wire v2 §3.5) starts and restarts its own host from
    # target/debug/<host_binary>; a target the suite cannot start grades N/A.
    host_binary = None
    # The durable class (wire v2 §3.7) serves its host with `--ledger PATH`
    # and writes that ledger with `<host_binary> ledger`; False grades N/A.
    serves_ledger = False
    # The suite holds target/debug/<host_binary>-redproof (the justfile's
    # conformance recipe builds it), so a class can serve it under a host break.
    redproof_host = False

    def serve_argv(self, binary, socket_path, state):
        return [binary, "serve", "--socket", socket_path]

    def host_socket(self, work):
        """Where a host the suite serves in `work` listens."""
        return os.path.join(work, "host.sock")

    def host_flags(self, argv):
        """Protocol flags for this product's serve argv; a product may return []."""
        return V.host_flags(argv)

    def serve_host(self, argv, log, env=None):
        """The host the suite serves from the profile's own argv and flags."""
        return Host(argv, log, env, profile=self)

    # Why the target cannot delete one of the suite's rows, or None: the
    # query class's delete assertions then grade N/A with this reason.
    NO_REMOVE = None

    def unavailable(self, name):
        """Why a cell cannot run on this machine, or None."""
        return None

    # Shared held and idempotency seams (cardo.wire-shared-profiles-v1). Once
    # discovery declares the behavior, a missing hook is red, never N/A.
    def held_fixture(self, run):
        raise MissingHook(self, "held_fixture", "discovery declares a held operation")

    def keyed_cases(self, run):
        """{operation: KeyedCase} for every declared non-built-in keyed operation."""
        raise MissingHook(self, "keyed_cases", "discovery declares a keyed operation")

    # class -> host label: the class runs only on that labelled host, in the
    # same aggregate grade.
    CLASS_HOSTS = {}

    def hosts(self):
        """{label: HostAssignment}: the already started labelled hosts."""
        return {}

    def neutral_binding(self):
        """{"binary": absolute cardo-proof, "cardo": exact revision,
        "protocol": {"major", "minor"}} for a product's neutral rows."""
        raise MissingHook(self, "neutral_binding", "neutral rows need an explicitly provisioned cardo-proof")


class CardoProfile(Profile):
    name = "cardo"
    # The wire version this target speaks; the v2 classes run only on 2.
    WIRE = 2
    format = "nonvisual"
    # A read operation the target declares beside the write op (wire v2 §1.2).
    read_op = "nonvisual.inspect"
    # Every edit kind the write op accepts.
    edit_kinds = ["nonvisual.put", "nonvisual.remove", "nonvisual.create", "upsert", "remove_by_key"]
    stale_codes = ["stale_revision", "stale_session", "stale_read"]
    # The event ring bound cardo-proof is composed with (wire v2 §3.1), per
    # document lane (§3.6).
    RING = {"events": 4096, "bytes": 33554432, "per": "document", "class": "live"}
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
            V.op("document.open"),
            {V.G: document_id, "durability": {"mode": "explicit_save", "path": path}},
        )["result"]
        return {"id": document_id, "session": result["session"], "revision": result["revision"]}

    def inspect(self, wire, doc):
        result = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]
        return result["session"], result["revision"], {node["id"] for node in result["nodes"]}

    def fenced(self, doc, args, session=None, revision=None, document_id=None):
        fence = {
            "kind": V.WHOLE,
            V.G: document_id or doc["id"],
            "session": session or doc["session"],
            "revision": doc["revision"] if revision is None else revision,
        }
        return dict(args, target={"fence": fence})

    def unfenced(self, doc, args):
        return dict(args, **{V.G: doc["id"]})

    def new_edit(self, node_id):
        return {"kind": "nonvisual.put", "id": node_id, "family": "metric", "value": 1}

    def bad_edit(self):
        return {"kind": "nonvisual.remove", "id": "no-such-node"}

    def put_edit(self, node_id, node_type, value):
        """A node of `node_type` whose payload is {"value": value}."""
        return {"kind": "nonvisual.put", "id": node_id, "family": node_type, "value": value}

    # The query class's two node types and where a put value's fields land
    # in the payload, so a target with other types can carry the same rows.
    query_types = {"metric": "metric", "ledger": "ledger"}

    def value_path(self, field):
        return f"value.{field}"

    def remove_edit(self, node_id):
        return {"kind": "nonvisual.remove", "id": node_id}

    def node_scoped(self, doc, args, reads):
        fence = {"kind": "node_scoped", V.G: doc["id"], "session": doc["session"], "reads": reads}
        return dict(args, target={"fence": fence})

    def committed_revision(self, response):
        return response["receipt"]["revision_after"]

    def receipt_id(self, response):
        return response["receipt"]["receipt_id"]

    def undo(self, wire, doc, redo=False):
        return wire.call(V.op("document.redo") if redo else V.op("document.undo"), self.fenced(doc, {}))

    def discovered(self, wire):
        entries = wire.ok(self.discover_op)["result"]["operations"]
        return [(entry["name"], entry["input"]) for entry in entries]

    def save(self, wire, doc, path):
        wire.ok(V.op("document.save"), {V.G: doc["id"], "path": path})

    def load(self, wire, doc, path):
        wire.ok(V.op("document.close"), {V.G: doc["id"]})
        result = wire.ok(
            V.op("document.open"),
            {V.G: doc["id"], "source": path, "durability": {"mode": "explicit_save"}},
        )["result"]
        return result["session"], result["revision"]

    def load_foreign(self, wire, doc, path, file_document_id):
        return wire.call(
            V.op("document.open"),
            {V.G: file_document_id, "source": path, "durability": {"mode": "explicit_save"}},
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
            "name": "nvext.wait", "holds": True, "effect": "read", "fences": "document",  # spelled at use: _nvext
            # Protocol 3 refuses an undescribed input field (wire v3 §4.1).
            "input": {"kind": "object", "fields": {
                "marker": {"kind": "string", "description": "a label the worker echoes"},
                "hold_ms": {"kind": "integer", "minimum": 0.0, "description": "how long to hold the answer"}}},
            "output": {"kind": "object", "fields": {}},
        }, {
            "name": "nvext.stamp",
            "idempotency": {"field": "request_id"},
            "input": {"kind": "object", "required": ["id"], "fields": {
                "id": {"kind": "string", "nonblank": True, "description": "the stamp node"},
                "pause": {"kind": "boolean", "description": "pause the worker first"},
                "request_id": {"kind": "string", "description": "the idempotency key"},
                "marker": {"kind": "string", "description": "a label the worker echoes"},
                "hold_ms": {"kind": "integer", "minimum": 0.0, "description": "how long to hold the answer"},
                "tally": {"kind": "boolean", "description": "stamp a new node per landing"}}},
            "output": {"kind": "object", "fields": {"count": {"kind": "integer", "minimum": 0.0}},
                       "required": ["count"]},
        }],
    }

    def provider_declared(self, wire):
        return any(name == "nvext.stamp" for name, _ in self.discovered(wire))

    # idempotency (wire v2 §10): the keyed worker op, its served declaration,
    # and whether discovery carries the `idempotency` key on every operation.
    idempotent_op = "nvext.stamp"
    IDEMPOTENCY = {"field": "request_id", "horizon_s": 3600}
    IDEMPOTENCY_KEY = True

    def idempotent_call(self, doc, node_id, **extra):
        """A keyed call, fenced at `doc`, that stamps a new node `<node_id>-<n>`
        on each landing."""
        return self.fenced(doc, dict(id=node_id, tally=True, **extra))

    def idempotent_reload(self, wire, horizon_s=None):
        """Reloads the keyed op's provider, optionally with another horizon."""
        declarations = self._nvext()
        if horizon_s is not None:
            next(op for op in declarations["operations"] if op["name"] == "nvext.stamp")["idempotency"]["horizon_s"] = horizon_s
        return wire.ok("registry.reload", declarations)

    def provider_off(self, wire):
        return wire.ok("registry.disable", {"provider": "nvext"})["result"]["generation"]

    def provider_on(self, wire):
        return wire.ok("registry.enable", self._nvext())["result"]["generation"]

    def _nvext(self):
        """NVEXT with each operation's fences in the graded protocol's names."""
        declarations = copy.deepcopy(self.NVEXT)
        for op in declarations["operations"]:
            if op.get("fences") == "document":
                op["fences"] = V.DOC
        return declarations

    # A keyed node type the refusal_detail class writes: (type, its natural
    # key field, the rest of a valid payload, its domain attributes).
    KEYED = ("nvingest.fact", "key", {}, {"source": "wiresuite"})

    def create_edit(self, node_id, node_type, payload):
        return {"kind": "nonvisual.create", "id": node_id, "type": node_type, "payload": payload}

    def law_batch(self):
        """A batch the target's domain refuses on a whole-candidate law, with
        the offending node id and rule; None where the domain has none."""
        return None

    # node_verbs (wire v2 §7): a generic type, the dotted payload paths a
    # patch sets and unsets, and a domain_only type.
    verb_type = "metric"
    verb_paths = ("value.n", "value.name")
    domain_only_type = "signal"

    def verb_payload(self, n):
        return {"value": {"n": n, "name": "v"}}

    def verb_scaffold(self, run, doc):
        """Commits what a verb_type node needs around it; answers its links."""
        return {}

    def pane_law(self, run, doc):
        """A domain rule a generic verb must still meet; None where the
        domain has no whole-document rule a generic type can break."""
        return None

    def batch_law(self, run, doc):
        """graph.batch call lists whose calls one at a time would break a
        whole-graph rule and whose result does not (wire v3 §7.1); None
        where the domain has no such rule."""
        return None

    # resources (wire v2 §18): cardo-proof's attachable probe type, whose node
    # names a window on a tmux server the suite starts.
    attach_type = "wiresuite.terminal"
    # Whether the suite can start, respawn and end the terminal an attachable
    # node names. False where the product's terminals are another owner's.
    owns_terminal = True

    def attach_node(self, run, doc, node_id, socket_path, session, window):
        """Commits an attachable node for the live window; answers its id."""
        _verb(run, doc, "node.set", {"id": node_id, "type": self.attach_type, "payload": {
            "socket": socket_path, "session": session, "window": window, "generation": 1}})
        return node_id

    def attach_window(self, run, doc, node_id, socket_path, session, window):
        """The (tmux socket, session:window) the attachable node names: the
        suite's own window, unless the product owns its windows."""
        return socket_path, f"{session}:{window}"

    def attach_respawn(self, run, doc, node_id):
        """Commits a change to the node's fence field (a respawn)."""
        generation = _nodes(run, doc)[2][node_id]["payload"]["generation"]
        _verb(run, doc, "node.patch", {"id": node_id, "set": {"generation": generation + 1}})

    def plain_node(self, run, doc):
        """Commits a node of a type that declares no attachable; answers its id."""
        if getattr(self, "verb_type", None) not in generic_types(run):
            return None
        links = self.verb_scaffold(run, doc)
        _verb(run, doc, "node.set", {"id": "plain-1", "type": self.verb_type, "payload": self.verb_payload(1),
                                     "links": links})
        return "plain-1"

    CELLS = []
    # Classes only this target hosts (cardo-proof's ingest runtime, wire §9).
    EXTRA = ["ingest"]
    host_binary = "cardo-proof"
    serves_ledger = True
    redproof_host = True

    # The reference fixtures: nvext.wait holds, nvext.stamp is keyed. A
    # profile that serves neither and supplies no product seam is red.
    def held_fixture(self, run):
        return ReferenceHeld(self, run)

    def keyed_cases(self, run):
        return {"nvext.stamp": ReferenceStamp(self, run)}


class ReferenceHeld(HeldFixture):
    """The reference held lifecycle: the nvext worker holds hold_ms."""

    attribution = "reference"

    def __init__(self, profile, run=None):
        if run is not None and not any(op["name"] == "nvext.wait" and op.get("provider") == "nvext"
                                       for op in _discover(run)["operations"]):
            raise MissingHook(profile, "held_fixture",
                              "no nvext reference fixture is served and the profile supplies no held lifecycle")
        self.p = profile

    def operations(self):
        return frozenset({"nvext.wait"})

    def operation(self):
        return "nvext.wait"

    def prepare(self, run, wire, stem):
        marker = run.path(f"held-{stem}-{uuid.uuid4()}.marker")
        doc = self.p.open(wire, f"held-{uuid.uuid4()}")
        return self.p.fenced(doc, {"hold_ms": 2000, "marker": marker})

    def reached(self, run, held, timeout=10):
        wait_for(lambda: os.path.exists(held.args["marker"]), timeout, "the declared held worker starts")
        return {"marker": held.args["marker"]}

    def release(self, run, held, not_before=None):
        """hold_ms elapses on its own."""

    def cleaned(self, run, held):
        return {"ready": True, "observations": {}}

    def restore(self, run):
        # Cancellation may fence the worker transport (H8 deliberately keeps
        # that existing behavior). Restore this fixture before other classes
        # reuse nvext; no later probe should inherit our cancelled worker.
        self.p.idempotent_reload(run.wire)


class ReferenceStamp(KeyedCase):
    """The reference keyed case: nvext.stamp stamps `<stem>-<n>` per landing."""

    attribution, kind = "reference", "worker"

    def __init__(self, profile, run):
        if profile.idempotent_op != "nvext.stamp":
            raise MissingHook(profile, "keyed_cases", "no nvext.stamp reference case and no product case")
        self.p, self.operation, self.declaration = profile, "nvext.stamp", profile.IDEMPOTENCY
        self.doc = run.doc("idempotency")

    def call(self, run, stem, key=None, hold=None):
        """The keyed call, fenced at the document's current revision."""
        self.doc["revision"] = run.state(self.doc)[1]
        extra = {"marker": run.path(f"{stem}.marker"), "hold_ms": int(hold * 1000)} if hold else {}
        return self.p.idempotent_call(self.doc, stem, request_id=key or f"key-{uuid.uuid4()}", **extra)

    def stamps(self, run, stem):
        return sorted(node for node in run.state(self.doc)[2] if node.startswith(stem + "-"))

    def effects(self, run, stem):
        return run.state(self.doc)[1], self.stamps(run, stem)

    def landed(self, run, before, after):
        stamps = len(after[1]) - len(before[1])
        return stamps if after[0] - before[0] == stamps else -1

    def hold(self, run, args):
        join = _held(run, self.operation, args)
        wait_for(lambda: os.path.exists(args["marker"]), 10, "the worker starts the held call")
        held = Held(self.operation, args, time.monotonic())
        held.join = join
        return held

    def release(self, run, held):
        return held.join()

    def cutoff(self, run):
        self.p.idempotent_reload(run.wire)

    @contextlib.contextmanager
    def horizon(self, run, seconds):
        """Reference-only: a product horizon is never mutated."""
        self.p.idempotent_reload(run.wire, horizon_s=seconds)
        try:
            yield
        finally:
            self.p.idempotent_reload(run.wire)


class FoundryProfile(CardoProfile):
    """foundry-kernel: the Foundry domain on cardo. Observations are written
    only by ingest, so its discovery declares no client write op and the
    four client-write classes grade N/A. query and replay write through the
    kernel's own ingest operation in fixture mode: the kernel is started with
    FOUNDRY_WRKP_FIXTURE=<--fixture>, and a write appends ingest edits to that
    file and wakes this profile's binding on the class's scratch document."""

    name = "foundry"
    format = "foundry"
    redproof_host = False
    # foundry moved to the collective rev (12bd05d, T-12070), so it reports
    # the per-document ring and the per-operation `idempotency` key like
    # cardo-proof; it declares no keyed operation of its own.
    idempotent_op = None
    host_binary = None
    read_op = "situation.read"
    # Foundry's fleet kernel declares one ingest operation per shard
    # (foundry_wrkp_0 to foundry_wrkp_3); the suite writes through the first.
    write_op = "foundry_wrkp_0.ingest"
    edit_kinds = ["upsert", "remove_by_key"]
    BINDING = "wiresuite"
    AT = "2026-10-15T00:00:00Z"
    # The query class's rows: a metric is a fitkit.finding (the suite's id in
    # `subject`, its value in the json `detail`), a ledger a metric.window
    # (id in `group`, value in `load`).
    query_types = {"metric": "fitkit.finding", "ledger": "metric.window"}
    # Per type: the key field carrying the suite's id, the value's field, the
    # rest of the natural key and the required payload.
    TYPES = {
        "fitkit.finding": ("subject", "detail", {"entry": "wiresuite"},
                           {"measured": 0, "threshold": 0, "since": AT, "mode": "live", "disposition": "remediate"}),
        "metric.window": ("group", "load", {"series": "wiresuite"},
                          {"n": 0, "p50": 0, "p90": 0, "max": 0, "count": 0, "last_at": AT}),
    }
    # A node-type-only provider for the generation class: foundry composes no
    # worker for a provider the suite brings.
    GENERATION_FIXTURE = {"provider": "wiresuite-gen", "version": "1", "node_types": [{
        "name": "wiresuite.gen", "schema_version": 1, "root": True,
        "payload": {"kind": "object", "fields": {"label": {"kind": "string"}}}}]}
    # Retain GEN for product profiles that use the generation fixture directly.
    GEN = GENERATION_FIXTURE
    CELLS = []
    EXTRA = []

    def __init__(self, workdir, fixture):
        super().__init__(workdir)
        self.fixture = fixture
        self.attached = None
        self.types = {}

    def value_path(self, field):
        return f"detail.{field}"

    def lines(self):
        with open(self.fixture) as handle:
            return sum(1 for line in handle if line.strip())

    def settle(self, wire, claim):
        """Wait until every binding has consumed the fixture and is idle (the
        kernel's own observations binding reads the same file)."""
        def behind():
            lines = self.lines()
            return [{key: b.get(key) for key in ("binding", V.G, "state", "cursor", "last_error")}
                    for b in wire.ok("ingest.status")["result"]["bindings"]
                    if b["state"] != "idle" or b["current_run"] is not None or b["cursor"] != lines]
        deadline = time.time() + 30
        while behind():
            check(time.time() < deadline, f"{claim} within 30 s", behind())
            time.sleep(0.05)

    def open(self, wire, document_id):
        if self.attached:  # one fixture feeds one scratch binding at a time
            wire.call("ingest.detach", {V.G: self.attached, "binding": self.BINDING})
        open(self.fixture, "w").close()
        doc = super().open(wire, document_id)
        wire.ok("ingest.attach", {V.G: document_id, "binding": self.BINDING, "operation": self.write_op,
                                  "config": {"project": "wiresuite", "wrkp_bin": "wrkp"}, "interval_ms": 3600000})
        self.attached = document_id
        self.settle(wire, "the scratch binding bootstraps")
        doc["revision"] = wire.ok(V.op("document.inspect"), {V.G: document_id})["result"]["revision"]
        return doc

    def write(self, run, doc, edits, args=None):
        check(args is None, "foundry writes only through ingest; a fenced write needs a client write op", args)
        wire = run.wire
        before = wire.ok("resync")["result"]["cursor"]
        revision = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]["revision"]
        with open(self.fixture, "a") as handle:  # one write, so the source never sees half a batch
            handle.write("".join(json.dumps(edit) + "\n" for edit in edits))
        wire.ok("ingest.wake", {V.G: doc["id"], "binding": self.BINDING})
        self.settle(wire, "the binding ingests the written lines")
        stream = Stream(run.socket_path, {"after": before, V.GS: [doc["id"]], "kinds": ["receipt"]})
        try:
            receipts = wait_for(lambda: len(stream.of("receipt")) >= stream.response["result"]["replayed"]
                                and stream.of("receipt"), 5, "the write's receipt is on the ring",
                                lambda: stream.response)
        finally:
            stream.close()
        receipt = receipts[-1][1]["detail"]
        check(receipt["revision_after"] == revision + 1, "one ingest write commits exactly once",
              {"before": revision, "receipts": [r[1]["detail"]["revision_after"] for r in receipts]})
        return {"id": "ingest", "ok": True, "receipt": receipt}

    def pipeline(self, run, doc, head, commits):
        refused = []
        for _ in range(commits):
            response = self.write(run, doc, [self.put_edit("o", self.query_types["ledger"], {"name": "o"})])
            if not response.get("ok"):
                refused.append(response)
        return refused

    def key(self, node_id):
        id_field, _, rest, _ = self.TYPES[self.types[node_id]]
        return dict(rest, **{id_field: node_id})

    def put_edit(self, node_id, node_type, value):
        self.types[node_id] = node_type
        _, value_field, _, fill = self.TYPES[node_type]
        key = self.key(node_id)
        return {"kind": "upsert", "type": node_type, "key": key, "payload": dict(fill, **key, **{value_field: value}),
                "domain": {"observed_at": self.AT, "writer_scope": ""}}

    def new_edit(self, node_id):
        return self.put_edit(node_id, self.query_types["metric"], 1)

    def remove_edit(self, node_id):
        return {"kind": "remove_by_key", "type": self.types[node_id], "key": self.key(node_id)}

    def logical(self, row):
        """The suite's node id for a row; None for the binding's cursor node."""
        spec = self.TYPES.get(row["type"])
        return row["payload"][spec[0]] if spec else None

    def setup(self, wire):
        wire.call("registry.disable", {"provider": "wiresuite-gen"})  # a crashed earlier run may have left it
        wire.ok("registry.enable", self.GEN)

    def provider_declared(self, wire):
        return any(t["name"] == "wiresuite.gen" for t in wire.ok(self.discover_op)["result"]["node_types"])

    # resources (wire v2 §18, Foundry): a work.seat row
    # is a seat as HRC last reported it, one row per seat across births. HRC
    # starts the seat's terminal and Foundry forwards HRC's attach descriptor,
    # so no fixture can put a terminal behind a row the suite ingests.
    attach_type = "work.seat"
    owns_terminal = False
    NO_TERMINAL = "HRC owns a Foundry seat's terminal; its descriptor is graded by praesidium_live.py"

    def _node_id(self, run, doc, node_type, field, value):
        ids = [node_id for node_id, node in _nodes(run, doc)[2].items()
               if node["type"] == node_type and node["payload"].get(field) == value]
        check(len(ids) == 1, f"one {node_type} node has {field} {value!r}", ids)
        return ids[0]

    def attach_node(self, run, doc, node_id, socket_path, session, window):
        # `project` names the kernel's opened project.
        edit = {"kind": "upsert", "type": "work.seat", "key": {"seat": node_id},
                "payload": {"project": "foundry", "seat": node_id, "generation": 1,
                            "session": node_id, "status": "started"},
                "domain": {"observed_at": self.AT, "writer_scope": ""}}
        doc["revision"] = self.write(run, doc, [edit])["receipt"]["revision_after"]
        return self._node_id(run, doc, "work.seat", "seat", node_id)

    def plain_node(self, run, doc):
        response = self.write(run, doc, [self.put_edit("plain-1", self.query_types["metric"], 1)])
        doc["revision"] = response["receipt"]["revision_after"]
        return self._node_id(run, doc, "fitkit.finding", "subject", "plain-1")

    def provider_off(self, wire):
        return wire.ok("registry.disable", {"provider": "wiresuite-gen"})["result"]["generation"]

    def provider_on(self, wire):
        return wire.ok("registry.enable", self.GEN)["result"]["generation"]


class ServedLifecycle:
    """A profile-owned process on a disposable root, with optional upstream."""

    # The scratch prefix under /tmp and the host's log name in the workdir.
    SCRATCH = "ws-product."
    LOG = "kernel.log"

    def __init__(self, workdir, *args):
        super().__init__(workdir, *args)
        self.fake = self.host = self.scratch = None

    def make_fake(self, scratch):
        """Start and answer the fake upstream, in `scratch`."""
        raise NotImplementedError

    def start(self):
        """The fake upstream and the kernel on it; answers its socket."""
        # Under /tmp: the sockets stay inside AF_UNIX's 104 bytes.
        self.scratch = tempfile.mkdtemp(prefix=self.SCRATCH, dir="/tmp")
        self.fake = self.make_fake(self.scratch)
        socket_path = self.host_socket(self.scratch)
        self.host = self.serve_host(self.serve_argv(self.host_binary, socket_path, None),
                         os.path.join(self.workdir, self.LOG))
        return socket_path

    def stop(self):
        if self.host is not None:
            self.host.stop()
        if self.fake is not None:
            self.fake.stop()
        if self.scratch:
            shutil.rmtree(self.scratch, ignore_errors=True)


class ServedProductProfile(ServedLifecycle, FoundryProfile):
    """An ingest-only product served on a private root over a fake upstream."""

    serves_ledger = False

    def __init__(self, workdir):
        super().__init__(workdir, None)

    def setup(self, wire):
        sources = wire.ok(self.discover_op)["result"].get("sources", [])
        check(not any(source.get("durability") == "ledger" for source in sources),
              f"{os.path.basename(self.host_binary)} declares no ledger source "
              "(else the durable classes are gradable: revisit serves_ledger)",
              sources)
        super().setup(wire)

    def binding(self, wire):
        bindings = wire.ok("ingest.status", {V.G: self.attached})["result"]["bindings"]
        return next((b for b in bindings if b["binding"] == self.BINDING), None)


class AspdProfile(ServedProductProfile):
    """raspd: aspd's Rust front door (agent-spaces crates/raspd, T-11835),
    from an ASP release, unmodified. Its embedded kernel projects raspd's own
    service state (serving release, Bun upstream health, per-op native,
    relayed and upstream_failed counts, recent compiles) into an ingest-only
    document through its aspd.observe operation.

    The suite serves its own raspd on a private root in front of aspd_fake.py,
    a fake Bun aspd. The only way to change what raspd observes is aspc
    traffic, so a write is one aspc request into raspd's aspc socket, then a
    wake of this profile's binding on the class's scratch document: one
    observation change, one commit. That carries the restart class, which
    needs commits and not particular rows. query and replay need the suite's
    own rows (named, valued, deleted), which aspc traffic cannot write; they
    are N/A here, and the aspd_projection cell grades the same reads (query,
    where, order, subscribe diffs, resume) over the rows raspd produces."""

    name = "aspd"
    format = "aspd"
    RING = CardoProfile.RING
    IDEMPOTENCY_KEY = True
    read_op = "document.inspect"  # spelled at use: V.op(p.read_op)
    write_op = "aspd.observe"
    SCRATCH = "ws-aspd."
    LOG = "raspd.log"
    CELLS = ["aspd_projection"]
    NO_SUITE_ROWS = ("aspd's rows are raspd's own observations; aspc traffic cannot write, "
                     "value or delete the suite's rows (aspd_projection grades these reads)")
    # The system aspd namespace's selected release, when the --aspd-release
    # flag names none.
    ACTIVE = os.path.expanduser("~/praesidium/var/aspd/service/active.json")

    def __init__(self, workdir, release):
        super().__init__(workdir)
        self.release = release
        # The release's launcher, an absolute path, so the host classes'
        # join(REPO, "target", "debug", host_binary) answers it unchanged.
        self.host_binary = os.path.join(release, "raspd") if release else None

    @classmethod
    def installed_release(cls):
        try:
            with open(cls.ACTIVE) as handle:
                return json.load(handle)["releasePath"]
        except (OSError, ValueError, KeyError):
            return None

    def make_fake(self, scratch):
        # raspd's usage metrics stay in the scratch, for this host and the
        # restart class's own (they inherit this environment).
        os.environ["ASP_USAGE_METRICS_VAR_ROOT"] = os.path.join(scratch, "var")
        return aspd_fake.FakeAspd(os.path.join(scratch, "bun.sock")).start()

    def host_socket(self, work):
        return os.path.join(work, "raspd-kernel.sock")

    def aspc_socket(self, kernel_socket):
        """raspd's aspc socket beside its kernel socket (under --prove-red,
        beside the break proxy, which sits in the same directory)."""
        return os.path.join(os.path.dirname(kernel_socket), "aspd.sock")

    def serve_argv(self, binary, socket_path, state):
        work = os.path.dirname(socket_path)
        return [binary, "serve", "--socket", self.aspc_socket(socket_path), "--upstream", self.fake.path,
                "--kernel-socket", socket_path, "--log", os.path.join(work, "raspd-requests.log")]

    def unavailable(self, name):
        if name in ("query", "replay"):
            return self.NO_SUITE_ROWS
        return None

    def aspc(self, kernel_socket, method, params=None):
        """One aspc request to the raspd beside `kernel_socket`; answers its reply."""
        conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        conn.settimeout(30)
        conn.connect(self.aspc_socket(kernel_socket))
        try:
            request = {**ATTRIBUTION, "jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}
            conn.sendall((json.dumps(request) + "\n").encode())
            reply = conn.makefile("r").readline()
        finally:
            conn.close()
        check(reply, f"raspd answers {method}", None)
        return json.loads(reply)

    def settle(self, wire, claim, runs=None):
        """Our binding idle with every run settled (and at least `runs`)."""
        def behind():
            binding = self.binding(wire)
            done = (binding and binding["state"] == "idle" and binding["current_run"] is None
                    and binding["runs"]["started"] == binding["runs"]["settled"]
                    and (runs is None or binding["runs"]["settled"] >= runs))
            return None if done else {"binding": binding}
        deadline = time.time() + 30
        while behind():
            check(time.time() < deadline, f"{claim} within 30 s", behind())
            time.sleep(0.05)

    def open(self, wire, document_id):
        if self.attached:  # one scratch binding at a time
            wire.call("ingest.detach", {V.G: self.attached, "binding": self.BINDING})
        doc = CardoProfile.open(self, wire, document_id)
        wire.ok("ingest.attach", {V.G: document_id, "binding": self.BINDING, "operation": self.write_op,
                                  "config": {}, "interval_ms": 3600000})
        self.attached = document_id
        self.settle(wire, "the scratch binding bootstraps", runs=1)
        doc["revision"] = wire.ok(V.op("document.inspect"), {V.G: document_id})["result"]["revision"]
        return doc

    def write(self, run, doc, edits, args=None):
        # Read the commit from ingest.status and the document.
        check(args is None, "aspd writes only through ingest; a fenced write needs a client write op", args)
        wire = run.wire
        revision = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]["revision"]
        before = self.binding(wire)
        for _ in edits:
            self.aspc(run.socket_path, "health")
        wire.ok("ingest.wake", {V.G: doc["id"], "binding": self.BINDING})
        self.settle(wire, "the binding ingests the request", runs=before["runs"]["settled"] + 1)
        after = self.binding(wire)
        last = after["last_run"] or {}
        now_at = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]["revision"]
        check(after["runs"]["settled"] == before["runs"]["settled"] + 1 and last.get("result") == "committed"
              and now_at == revision + 1, "one aspc request commits exactly once",
              {"before": revision, "after": now_at, "runs": [before["runs"], after["runs"]], "last_run": last})
        return {"id": "ingest", "ok": True, "receipt": {"receipt_id": last["receipt_id"], "revision_after": now_at}}

    def new_edit(self, node_id):
        return {"aspd": "health", "node": node_id}

    def put_edit(self, node_id, node_type, value):
        return {"aspd": "health", "node": node_id}

    def remove_edit(self, node_id):
        raise NotImplementedError(self.NO_SUITE_ROWS)


class UiProfile(CardoProfile):
    """cardo-ui (wire v2 §4): the cardo wire with the `ui` domain. Scratch
    documents carry window roots; the served document `ui` is the fixture."""

    name = "cardo-ui"
    format = "ui"
    write_op = "ui.apply_batch"
    idempotent_op = None
    fixture_document = "ui"
    read_op = "document.inspect"  # spelled at use: V.op(p.read_op)
    edit_kinds = ["ui.create", "ui.patch", "ui.move", "ui.remove", "upsert", "remove_by_key"]
    codes = dict(CardoProfile.codes, batch_refused="ui.unknown_node")

    def new_edit(self, node_id):
        return {"kind": "ui.create", "id": node_id, "type": "window", "payload": {"title": node_id}}

    def bad_edit(self):
        return {"kind": "ui.remove", "id": "no-such-node"}

    # The query class's rows on ui root types: a metric is a mount (its name
    # in `socket`, its n in `generation`), a ledger a window (name in title).
    query_types = {"metric": "mount", "ledger": "window"}

    def value_path(self, field):
        return {"name": "socket", "n": "generation"}[field]

    def put_edit(self, node_id, node_type, value):
        if node_type == "mount":
            payload = {"name": node_id, "socket": value["name"], "documents": [], "generation": value.get("n", 0)}
        else:
            payload = {"title": value["name"]}
        # A put of an id this run created is a patch; ids are per-run unique.
        if node_id in self.put_ids:
            return {"kind": "ui.patch", "id": node_id, "set": payload}
        self.put_ids.add(node_id)
        return {"kind": "ui.create", "id": node_id, "type": node_type, "payload": payload}

    def remove_edit(self, node_id):
        self.put_ids.discard(node_id)
        return {"kind": "ui.remove", "id": node_id}

    def __init__(self, workdir):
        super().__init__(workdir)
        self.put_ids = set()

    KEYED = ("mount", "name", {"socket": "wiresuite", "documents": [], "generation": 0}, {})

    def create_edit(self, node_id, node_type, payload):
        return {"kind": "ui.create", "id": node_id, "type": node_type, "payload": payload}

    def law_batch(self):
        """A workspace without a main slot (wire v2 §4.2)."""
        edits = [self.create_edit("pl-w", "window", {"title": "pl"}),
                 dict(self.create_edit("pl-ws", "workspace", {"name": "pl", "archived": False}),
                      parent="pl-w", order="a")]
        return edits, "pl-ws", "pane_law/one_main"

    PROVIDER = "ui"
    serves_ledger = False
    redproof_host = False

    @property
    def host_binary(self):
        """cardo-ui is a protocol 3 App; protocol 2 is cardo-ui-p2 (T-13538)."""
        return "cardo-ui" if V.v3 else "cardo-ui-p2"

    def serve_argv(self, binary, socket_path, state):
        if V.v3:
            return [binary, "--socket", socket_path]
        return [binary, "serve", "--socket", socket_path, "--state", state]

    # node_verbs: leaf and mount are generic; the pane law owns the rest.
    verb_type = "leaf"
    verb_paths = ("state.n", "state.name")
    domain_only_type = "window"

    def verb_payload(self, n):
        return {"kind": "empty", "binding": {}, "state": {"n": n, "name": "v"}}

    def _tab(self, run, doc, stem):
        """A window, workspace, main slot and tab; answers the tab's id."""
        ids = [f"{stem}-{part}" for part in ("w", "ws", "s", "t")]
        under = lambda i: {"parent": ids[i - 1], "order": "a"} if i else {}
        payloads = [("window", {"title": stem}), ("workspace", {"name": stem, "archived": False}),
                    ("slot", {"placement": "main", "shown": True}), ("tab", {"hidden": False})]
        _write(run, doc, [dict({"kind": "ui.create", "id": i, "type": t, "payload": body}, **under(n))
                          for n, (i, (t, body)) in enumerate(zip(ids, payloads))])
        return ids[-1]

    def verb_scaffold(self, run, doc):
        return {"tree": {"parent": self._tab(run, doc, "vs"), "order": "m"}}

    def pane_law(self, run, doc):
        """A container holding two leaves under a fresh tab; answers the
        verbs that break the pane law and the rule each names."""
        tab = self._tab(run, doc, "pl")
        leaf = {"kind": "empty", "binding": {}, "state": {}}
        _write(run, doc, [
            {"kind": "ui.create", "id": "pl-c", "type": "container", "parent": tab, "order": "a",
             "payload": {"direction": "horizontal", "ratio": 0.5}},
            {"kind": "ui.create", "id": "pl-l1", "type": "leaf", "parent": "pl-c", "order": "a", "payload": leaf},
            {"kind": "ui.create", "id": "pl-l2", "type": "leaf", "parent": "pl-c", "order": "b", "payload": leaf}])
        return [
            ("node.set", {"id": "pl-i", "type": "leaf", "payload": {"kind": "island", "binding": {}, "state": {}},
                          "links": {"tree": {"parent": tab, "order": "b"}}}, "pane_law/island_binding"),
            ("node.patch", {"id": "pl-l1", "set": {"kind": "resource"}}, "pane_law/resource_binding"),
            ("node.remove", {"id": "pl-l1"}, "pane_law/container_arity"),
        ]

    def batch_law(self, run, doc):
        """A container and its two leaves in three calls: after the first
        the container has no children, which pane_law/container_arity
        refuses; the final candidate keeps the law."""
        tab = self._tab(run, doc, "bl")
        leaf = lambda node_id, order: {"op": "node.set", "args": {
            "id": node_id, "type": "leaf", "payload": {"kind": "empty", "binding": {}, "state": {}},
            "links": {"tree": {"parent": "bl-c", "order": order}}}}
        return [[{"op": "ui.apply_batch", "args": {"edits": [
                    {"kind": "ui.create", "id": "bl-c", "type": "container", "parent": tab, "order": "a",
                     "payload": {"direction": "horizontal", "ratio": 0.5}}]}},
                 leaf("bl-l1", "a"), leaf("bl-l2", "b")]]

    def provider_declared(self, wire):
        return any(name == self.write_op for name, _ in self.discovered(wire))

    def provider_off(self, wire):
        self.declarations = self.provider_declarations(wire)
        return wire.ok("registry.disable", {"provider": self.PROVIDER})["result"]["generation"]

    def provider_on(self, wire):
        return wire.ok("registry.enable", self.declarations)["result"]["generation"]

    def provider_declarations(self, wire):
        """The `ui` provider's declarations, rebuilt from the wire v2
        discovery projection, so re-enabling restores what was disabled."""
        result = wire.ok(self.discover_op)["result"]
        mine = lambda key: [entry for entry in result[key] if entry["provider"] == self.PROVIDER]
        strip = lambda entry, *keys: {k: v for k, v in entry.items() if k not in ("provider",) + keys}
        operations = []
        for entry in mine("operations"):
            operation = strip(entry, "fences_on")
            operation["fences"] = entry["fences_on"]
            operations.append(operation)
        version = next(p["version"] for p in result["providers"] if p["name"] == self.PROVIDER)
        return {
            "provider": self.PROVIDER, "version": version,
            "node_types": [strip(entry, "address_fields") for entry in mine("node_types")],
            "hierarchies": [strip(entry) for entry in mine("hierarchies")],
            "edit_kinds": [strip(entry) for entry in mine("edit_kinds")],
            "errors": [strip(entry) for entry in mine("errors")],
            "operations": operations,
        }

    EXTRA = []


class ArrisProfile(Profile):
    name = "arris"
    WIRE = 2
    read_op = "document.inspect"  # spelled at use: V.op(p.read_op)
    edit_kinds = []  # Arris's edit vocabulary is on discovery.geometry_contract.
    stale_codes = ["revision_conflict", "session_mismatch"]
    # arris projects cardo's discovery unchanged, so the ring is cardo's shape.
    RING = CardoProfile.RING
    # arris's flat fence (session_token, expected_revision) is unknown
    # arguments to cardo's document.query, which names the key (query.rs:79).
    QUERY_FENCE_REFUSAL = "invalid_argument"
    # Arris declares no keyed operation; the idempotency class grades N/A.
    IDEMPOTENCY_KEY = False
    idempotent_op = None
    query_types = {"metric": "arris.text", "ledger": "arris.group"}

    def query_fence(self, doc):
        return self.fenced(doc, {})

    def write_at_read_fence(self, run, doc, fence, edits):
        # No field translation: the read fence itself is presented verbatim.
        return run.wire.call(self.write_op, dict(edits=edits, **fence))

    def fence_revision(self, fence):
        return fence["expected_revision"]

    def session_field(self):
        return "session_token"

    def builtin_operations(self):
        # Arris's existing lifecycle vocabulary; absent verbs are not added
        # to its protocol merely to imitate the reference host.
        aliases = {V.op("document.open"): "document.create", V.op("document.undo"): "history.undo",
                   V.op("document.redo"): "history.redo", "registry.enable": "provider.enable",
                   "registry.disable": "provider.disable", "registry.reload": "provider.reload"}
        absent = {V.op("document.close"), "ids.provision", "registry.reload"}
        result = {}
        for name, (fences, effect) in built_ins().items():
            if name in absent:
                continue
            actual = aliases.get(name, name)
            provider = "cardo" if actual in {V.op("document.query"), "query.subscribe", "registry.discover", "resync", "events.subscribe"} else "arris"
            result[name] = (actual, provider, fences, effect)
        return result

    def discovery_lifecycle(self, run):
        before = _discover(run)
        mine = lambda d: {entry["name"] for entry in d["node_types"] if entry["provider"] == self.PROVIDER}
        expected = mine(before)
        check(expected, "the profile provider declares node types", before["providers"])
        self.provider_off(run.wire)
        try:
            check(not mine(_discover(run)), "disabling a provider removes its node types", expected)
        finally:
            self.provider_on(run.wire)
        check(mine(_discover(run)) == expected, "enabling restores every provider node type", expected)

    def reset_session(self, wire, doc):
        path = os.path.join(self.workdir, "query-reset.arris.json")
        self.save(wire, doc, path)
        session, revision = self.load(wire, doc, path)
        return self.query_fence(dict(id=doc["id"], session=session, revision=revision))

    def logical(self, row):
        return None if row["type"] in ("arris.page", "arris.defs") else row["id"]

    def value_path(self, field):
        return {"name": "text", "n": "size"}.get(field, field)

    def put_edit(self, node_id, node_type, value):
        if node_type == "arris.group":
            exists = node_id in self.query_nodes
            self.query_nodes.add(node_id)
            return {"kind": "rename_group" if exists else "create_group", "group_id": node_id,
                    "display_name": value.get("name", node_id)}
        payload = {"text": value.get("name", node_id), "size": value.get("n", 1), "face": "sans"}
        exists = node_id in self.query_nodes
        self.query_nodes.add(node_id)
        return ({"kind": "set_properties", "object_id": node_id, "properties": payload} if exists else
                {"kind": "create_object", "object_id": node_id, "type": node_type, "payload": payload})

    def remove_edit(self, node_id):
        self.query_nodes.discard(node_id)
        return {"kind": "delete_object", "object_id": node_id}
    format = "arris"
    # Wire = core + 1: a created document is wire revision 1 and core 0, and
    # the saved file carries the core revision (arris-kernel-arris-domain
    # src/revision.rs).
    created_revision = 1
    write_op = "mutation.apply_batch"
    discover_op = "registry.discover"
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
        self.query_nodes = set()

    def open(self, wire, document_id):
        self.query_nodes.clear()
        active = wire.call(V.op("document.inspect"))
        if active.get("ok"):
            previous = active["result"][V.G]
            wire.ok(V.op("document.save"), {V.G: previous, "path": os.path.join(self.workdir, "previous.arris.json")})
        result = wire.ok("document.create", {V.G: document_id, "page": {"width": 100, "height": 100}})["result"]
        return {"id": document_id, "session": result["session_token"], "revision": result["revision"]}

    def inspect(self, wire, doc):
        result = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]
        ids = {group["group_id"] for group in result.get("groups", [])}
        ids |= {obj["object_id"] for obj in result["objects"]}
        return result["session_token"], result["revision"], ids

    def fenced(self, doc, args, session=None, revision=None, document_id=None):
        return dict(
            args,
            **{V.G: document_id or doc["id"]},
            session_token=session or doc["session"],
            expected_revision=doc["revision"] if revision is None else revision,
        )

    def unfenced(self, doc, args):
        return dict(args, **{V.G: doc["id"]}, expected_revision=doc["revision"])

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
        return [(entry["name"], entry["input"]) for entry in entries]

    def save(self, wire, doc, path):
        wire.ok(V.op("document.save"), {V.G: doc["id"], "path": path})

    def load(self, wire, doc, path):
        result = wire.ok("document.load", {"path": path})["result"]
        return result["session_token"], result["revision"]

    def load_foreign(self, wire, doc, path, file_document_id):
        self.save(wire, doc, os.path.join(self.workdir, "before-foreign.arris.json"))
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
        "arris_wire_is_core_plus_one",
        "arris_load_receipt_shape_is_fixed",
        "arris_refuses_a_cross_kind_duplicate_id_with_a_fix",
        "arris_load_refuses_missing_parent_group",
        "arris_load_refuses_unknown_owner",
        "arris_load_refuses_native_invalid",
        "arris_load_refuses_envelope_version_unsupported",
    ]
    EXTRA = []


def _evidence(directory, stem):
    """A class's evidence file <stem>.json, opened exclusively: legs graded at
    once can stamp the same second, and neither overwrites the other's (the
    later one takes <stem>-2.json)."""
    os.makedirs(directory, exist_ok=True)
    for n in itertools.count(1):
        try:
            return open(os.path.join(directory, f"{stem}.json" if n == 1 else f"{stem}-{n}.json"), "x")
        except FileExistsError:
            continue


# --- shared steps ------------------------------------------------------------------


class Run:
    def __init__(self, wire, profile, workdir, socket_path=None, artifact_dir=None, break_mode=None,
                 report=None, host="graded"):
        self.wire, self.p, self.workdir = wire, profile, workdir
        self.socket_path, self.artifact_dir = socket_path, artifact_dir
        # The grade's evidence collector (a private one when omitted) and the
        # label of the host this run talks to.
        self.report = report if report is not None else Report(echo=False)
        self.host = host
        # Under --prove-red, the break a class that serves its own host puts
        # in front of it (front below).
        self.break_mode = break_mode
        self.count = 0

    @contextlib.contextmanager
    def front(self, upstream):
        """The socket a class that serves its own host talks to: the host's,
        or under --prove-red its break_proxy in front of it. The proxy dials
        the host per connection, so it survives a host restart."""
        if not self.break_mode:
            yield upstream
            return
        listen = os.path.join(os.path.dirname(upstream), "red.sock")
        proxy = break_proxy(listen, upstream, self.break_mode, self.p.write_op)
        if proxy is None:
            raise RuntimeError(f"break_proxy --mode {self.break_mode} did not serve")
        try:
            yield listen
        finally:
            proxy.kill()
            proxy.wait()

    def doc(self, stem):
        self.count += 1
        return self.p.open(self.wire, f"{self.p.name}-{stem}-{os.getpid()}-{self.count}")

    def state(self, doc):
        return self.p.inspect(self.wire, doc)

    def commit(self, doc, *node_ids):
        before = doc["revision"]
        response = self.p.write(self, doc, [self.p.new_edit(i) for i in node_ids])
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
        error = self.wire.refused(self.p.write_op, args, V.code(self.p.codes[code]), claim)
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
        allowed = {"id", "ok", "result", "receipt"} | ({"generation"} if V.v3 else set())
        check(set(response) <= allowed and "result" in response,
              "a success line is {id, ok, result[, receipt, generation]}", sorted(response))
        if V.v3:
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
    wire.refused("trial.begin", {}, "unknown_operation" if V.v3 else p.codes["unknown_operation"], "the removed trial operation")
    error = wire.refused("no.such.operation", {}, "unknown_operation" if V.v3 else p.codes["unknown_operation"], "an unknown operation")
    check(isinstance(error.get("message"), str) and error["message"], "a refusal carries a message", error)
    if V.v3:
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


def discovery(run):
    if run.p.WIRE == 2:
        run.wire.line("{")  # exercise the envelope refusal even in an isolated red leg
    if run.p.WIRE == 2:  # first, so its break shows the v2 checks going red
        _discovery_v2(run)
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


# --- discovery, wire v2 §1 -------------------------------------------------------------

DISCOVERY_KEYS = {"generation", "providers", "ring", "operations", "node_types", "node_families",
                  "hierarchies", "edit_kinds", "errors", "fence_kinds"}
NODE_TYPE_KEYS = {"name", "provider", "schema_version", "family", "description", "payload", "parents", "root",
                  "natural_key", "observation", "capabilities", "ports", "edits", "hints"}
HINT_KEYS = {"title_field", "summary_fields", "icon", "sort"}
NONE, READ, WRITE = "none", "read", "write"


def built_ins():
    """Built-in -> (fences_on, effect), wire v2 §1.1, in the graded protocol's names."""
    return {
        V.op("document.open"): (V.DOC, WRITE), V.op("document.close"): (V.DOC, WRITE),
        V.op("document.save"): (V.DOC, WRITE), V.op("document.inspect"): (V.DOC, READ),
        V.op("document.query"): (V.DOC, READ), "query.subscribe": (NONE, READ),
        V.op("document.undo"): (V.DOC, WRITE), V.op("document.redo"): (V.DOC, WRITE), "ids.provision": (V.DOC, WRITE),
        "registry.discover": (NONE, READ), "registry.enable": (NONE, WRITE), "registry.disable": (NONE, WRITE),
        "registry.reload": (NONE, WRITE), "resync": (NONE, READ), "events.subscribe": (NONE, READ),
        "session.shutdown": (NONE, READ),
        **({"graph.batch": (V.DOC, WRITE)} if V.v3 else {}),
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


def _discovery_v2(run):
    p = run.p
    result = _discover(run)
    # 1. one object with exactly the §1.1 keys
    # `sources` (§3.7) is optional: a kernel that has not taken it (arris) omits it.
    # So is `subscriptions` (subscriptions §7): only a kernel given a registry has it.
    marker = "protocol" if V.v3 else "wire"
    # Protocol 3 adds the batch deadline (§7.1) and declared app-feed edges (lattice §7.1).
    batch_key = {"batch_seconds_max", "feeds"} if V.v3 else set()
    # The owner's pure read also feeds app status and graph moves. These
    # internal members, like card inputs, must never expand public discovery.
    internal_keys = {"guides", "graphs", "unavailable", "graphs_directory"}
    check(isinstance(result, dict) and internal_keys.isdisjoint(result)
          and set(result) - {"sources", "subscriptions"} == DISCOVERY_KEYS | {marker} | batch_key,
          "discovery answers one object with exactly the wire v2 keys",
          sorted(result) if isinstance(result, dict) else result)
    if V.v3:
        check(result["protocol"] == {"major": 3, "minor": PROTOCOL_MINOR}, f"the shape marker is protocol: {{major: 3, minor: {PROTOCOL_MINOR}}}",
              result["protocol"])
    else:
        check(result["wire"] == 2, "the shape marker is wire: 2", result["wire"])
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
        check(NODE_TYPE_KEYS <= set(entry), f"node type {entry.get('name')} carries every wire v2 key",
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
        check(kind is not None, f"edit kind {name} is discovered", sorted(edit_kinds))
        check(isinstance(kind.get("schema"), dict) and kind["schema"].get("kind") == "object",
              f"edit kind {name} has an object schema", kind)
    # 6. the error vocabulary
    errors = _named(result["errors"], "code")
    for code in p.stale_codes + ["lag"] + (["owner_required", "owner_unknown"] if V.v3 else []):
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


def fence(run):
    p = run.p
    doc = run.doc("fence")
    run.commit(doc, "n-1")
    if V.v3 and p.name == "cardo":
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
    if V.v3:
        check("read" in error["message"] and any(
            v.get("path") == "target.fence" and "graph.query" in v.get("fix", "")
            and "args.target.fence" in v.get("fix", "") for v in error["details"].get("violations", [])),
            "a missing fence explains how to read and send the fence", error)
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


def _history(p, doc, redo=False):
    op = {("cardo", False): V.op("document.undo"), ("cardo", True): V.op("document.redo"),
          ("arris", False): "history.undo", ("arris", True): "history.redo"}[(p.name == "arris" and "arris" or "cardo", redo)]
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


CLASSES = [envelope, discovery, fence, revision, atomicity, persistence, generation]
# The classes that grade a client's fenced writes: N/A on a kernel whose
# discovery declares no client write op (wire v2 §0 ruling).
CLIENT_WRITE_CLASSES = ["fence", "revision", "atomicity", "persistence", "refusal_detail"]
GRAPH_CLASSES = {"fence", "revision", "atomicity", "persistence", "query", "replay", "restart",
                 "durable", "subscriptions", "cause", "node_verbs", "refusal_detail", "resources",
                 "idempotency", "ingest", "ingest_ledger", "rebuild_live", "bootstrapping",
                 "keyed_one_batch", "keyed_unknown_target", "keyed_cascade", "keyed_relink", "perf", "batch",
                 "routing", "owners", "held_answers"}
# The wire v2 classes the red leg proves red behind break_proxy.py --mode
# <class> (wire v2 §0).
RED_CLASSES = ["envelope", "fence", "revision", "atomicity", "persistence", "generation",
               "discovery", "query", "replay", "restart", "durable", "node_verbs", "refusal_detail", "resources",
               "idempotency", "subscriptions"]


# --- wire v2 classes (docs/cardo-wire-v2.md), graded only where WIRE == 2 ----------


ROW_KEYS = {"id", "type", "revision", "payload", "domain", "links"}


def _write(run, doc, edits, args=None):
    """A fenced write of `edits` that must commit; returns its response."""
    response = run.p.write(run, doc, edits, args)
    check(response.get("ok") is True, "the write commits", response)
    doc["revision"] = run.p.committed_revision(response)
    return response


def _nested(path, value):
    """{"a": {"b": value}} for the dotted path "a.b"."""
    for part in reversed(path.split(".")):
        value = {part: value}
    return value


def _at(payload, path):
    for part in path.split("."):
        payload = payload.get(part, {}) if isinstance(payload, dict) else {}
    return payload


def _ids(run, rows):
    """The suite's node ids of `rows`, in row order, without a target's own
    bookkeeping rows (an ingest cursor)."""
    return [run.p.logical(row) for row in rows if run.p.logical(row) is not None]


def _by_id(run, rows, expected, claim):
    """`rows` are exactly the `expected` suite nodes, ordered by row id."""
    ids = [row["id"] for row in rows if run.p.logical(row) is not None]
    check(ids == sorted(ids) and sorted(_ids(run, rows)) == sorted(expected) and len(ids) == len(expected),
          claim, {"rows": [[row["id"], run.p.logical(row)] for row in rows], "expected": expected})


def client_write_ops(run):
    """The kernel's client write ops (wire v2 §0 ruling): command ops of a
    provider other than cardo (whose built-ins undo, redo and ids.provision
    are the kernel's, not a client write surface) with effect write and
    fences_on document."""
    operations = run.wire.ok("registry.discover")["result"].get("operations", [])
    return sorted(op["name"] for op in operations if isinstance(op, dict) and op.get("provider") != "cardo"
                  and op.get("kind") == "command" and op.get("effect") == WRITE and op.get("fences_on") == V.DOC)


def graph_available(run):
    """A graph/type/ingest surface, as discovered before lifecycle probes."""
    if not V.v3:
        return True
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


def history_refusal(run, doc):
    """The graph policy the host advertised or the profile actually opened."""
    if not V.v3:
        return None
    if run.wire.graph_modes.get(doc["id"], {}).get("ingest_only"):
        return "projection_read_only"
    graphs = run.wire.ok("kernel.status")["result"].get("graphs", [])
    if any(g.get("graph") == doc["id"] and g.get("app_written") for g in graphs):
        return "graph_read_only"
    return None


def check_history_refusal(run, doc, redo=False):
    code = history_refusal(run, doc)
    if code:
        before = run.state(doc)
        response = run.p.undo(run.wire, doc, redo=redo)
        check(response.get("error", {}).get("code") == code, "the graph's declared policy refuses history writes", response)
        _violations(response["error"], "a read-only graph's history refusal")
        run.unchanged(doc, before, "refused history write")
        return True
    op, _ = _history(run.p, doc, redo)
    if op not in _named(_discover(run)["operations"]):
        print(f"N/A   {run.p.name} history: {op} is not declared")
        return True
    return False


def query(run):
    p, wire = run.p, run.wire
    metric, ledger, path = p.query_types["metric"], p.query_types["ledger"], p.value_path
    doc = run.doc("query")
    _write(run, doc, [p.put_edit("m-1", metric, {"name": "loc", "n": 9}),
                      p.put_edit("m-2", metric, {"name": "loc", "n": 10}),
                      p.put_edit("l-1", ledger, {"name": "loc"})])

    # 1. Every row, by id, at the inspected fence and the resync cursor.
    inspected = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]
    result = wire.ok(V.op("document.query"), {V.G: doc["id"]})["result"]
    _by_id(run, result["rows"], ["l-1", "m-1", "m-2"], "an unfiltered query returns every row ordered by id")
    check(all(set(row) == ROW_KEYS for row in result["rows"]), "a row is {id, type, revision, payload, domain, links}",
          result["rows"])
    check(result["fence"] == p.query_fence(dict(id=doc["id"], session=inspected[p.session_field()], revision=inspected["revision"])),
          "the query's fence is the inspected whole-document fence", [result["fence"], inspected])
    cursor = wire.ok("resync")["result"]["cursor"]
    check(result["cursor"] == cursor, "the query's cursor is resync's when nothing moved", [result["cursor"], cursor])

    if client_write_ops(run):
        presented = p.write_at_read_fence(run, doc, result["fence"],
                                          [p.put_edit("m-1", metric, {"name": "loc", "n": 9})])
        check(presented.get("ok") is True, "a read fence presented unchanged to a write commits", presented)
        doc["revision"] = p.committed_revision(presented)
    else:
        print(f"N/A   {p.name} query read-fence write: no client write op declared")

    # 2. Filter, projection, numeric order and paging.
    _write(run, doc, [p.put_edit("m-3", metric, {"name": "files", "n": 2})])
    typed = wire.ok(V.op("document.query"), {V.G: doc["id"], "type": metric})["result"]
    _by_id(run, typed["rows"], ["m-1", "m-2", "m-3"], "type filters")
    check(all(row["type"] == metric for row in typed["rows"]), "type filters to that type only", typed)
    where = wire.ok(V.op("document.query"), {V.G: doc["id"], "where": {path("name"): "files"}})["result"]
    check(_ids(run, where["rows"]) == ["m-3"], "where filters on a nested payload path", where)
    projected = wire.ok(V.op("document.query"), {V.G: doc["id"], "type": metric,
                                           "fields": [path("n")]})["result"]
    check([row["id"] for row in projected["rows"]] == [row["id"] for row in typed["rows"]]
          and [row["payload"] for row in projected["rows"]]
          == [_nested(path("n"), {"m-1": 9, "m-2": 10, "m-3": 2}[p.logical(row)]) for row in typed["rows"]],
          "fields projects the payload", projected)
    ordered = wire.ok(V.op("document.query"), {V.G: doc["id"], "type": metric,
                                         "order": [{"field": path("n"), "dir": "desc"}]})["result"]
    check(_ids(run, ordered["rows"]) == ["m-2", "m-1", "m-3"], "order desc on a numeric path orders numerically",
          ordered)
    seen, after = [], None
    while True:
        args = {V.G: doc["id"], "limit": 1}
        if after:
            args["after"] = after
        page = wire.ok(V.op("document.query"), args)["result"]
        check(len(page["rows"]) <= 1, "a page holds at most limit rows", page)
        seen += page["rows"]
        after = page["next"]
        if after is None:
            break
    _by_id(run, seen, ["l-1", "m-1", "m-2", "m-3"], "paging yields every row exactly once")
    first = wire.ok(V.op("document.query"), {V.G: doc["id"], "limit": 1})["result"]
    check(first["next"], "limit 1 over four rows yields next", first)
    _write(run, doc, [p.put_edit("l-2", ledger, {"name": "other"})])
    stale = wire.refused(V.op("document.query"), {V.G: doc["id"], "limit": 1, "after": first["next"]}, "stale_page",
                         "a page after a commit")
    check(stale.get("details", {}).get("fence") == p.query_fence(doc),
          "stale_page carries the native current read fence", stale)

    # 3. A row's revision is a node read predicate. A fenced read needs a
    # client write op; a kernel without one (wire v2 §0 ruling) has no write
    # to present it on.
    rows = wire.ok(V.op("document.query"), {V.G: doc["id"]})["result"]["rows"]
    actual = {p.logical(row): row["id"] for row in rows}
    if client_write_ops(run) and "node_scoped" in _discover(run)["fence_kinds"]:
        row = next(row for row in rows if p.logical(row) == "m-1")
        reads = [{"kind": "node", "id": row["id"], "revision": row["revision"]}]
        edit = {"edits": [p.put_edit("m-1", metric, {"name": "loc", "n": 8})]}
        _write(run, doc, None, p.node_scoped(doc, edit, reads))
        wire.refused(p.write_op, p.node_scoped(doc, edit, reads), "stale_read", "the row's read after it changed")
    else:
        print(f"N/A   {p.name} query check 3: no client write op or node_scoped fence declared")

    # 6. Refusals.
    wire.refused(V.op("document.query"), p.fenced(doc, {V.G: doc["id"]}), p.QUERY_FENCE_REFUSAL,
                 "a fence on document.query")
    bad = Wire(run.socket_path)
    try:
        bad.refused("query.subscribe", {V.G: doc["id"], "order": [{"field": "id"}]}, "invalid_argument",
                    "order on query.subscribe")
    finally:
        bad.sock.close()

    # 4. Subscribe: snapshot, then diffs tagged with the causing receipt.
    loc = {V.G: doc["id"], "type": metric, "where": {path("name"): "loc"}}
    stream = Stream(run.socket_path, loc, op="query.subscribe")
    try:
        check(stream.response.get("ok") is True, "query.subscribe succeeds", stream.response)
        snapshot = stream.response["result"]
        expected = wire.ok(V.op("document.query"), loc)["result"]
        check(snapshot["rows"] == expected["rows"] and snapshot["fence"] == expected["fence"],
              "the subscribe reply is the matching snapshot", [snapshot, expected])
        stream.wire.file.write(json.dumps({**ATTRIBUTION, "id": "again", "op": "resync", "args": {}}) + "\n")
        stream.wire.file.flush()
        refused = wait_for(lambda: [line for _, line in stream.events if line.get("id") == "again"], 5,
                           "a second request on a subscribed connection is answered", lambda: stream.events)[0]
        check(refused.get("error", {}).get("code") == "connection_subscribed",
              "a second request on a subscribed connection refuses connection_subscribed", refused)

        def next_diff(count, claim):
            return wait_for(lambda: len(stream.diffs()) >= count and stream.diffs()[count - 1], 5, claim,
                            lambda: stream.events)

        created = _write(run, doc, [p.put_edit("m-5", metric, {"name": "loc", "n": 1})])
        diff = next_diff(1, "a commit creating a matching node yields a diff")
        check(_ids(run, diff.get("upsert", [])) == ["m-5"] and diff.get("remove") == [],
              "the diff upserts exactly the created row", diff)
        actual["m-5"] = diff["upsert"][0]["id"]
        check(diff.get("receipt_id") == p.receipt_id(created), "the diff carries the commit's receipt id",
              [diff, created.get("receipt")])
        check(diff["fence"] == p.query_fence(doc), "the diff carries the native write-presentable fence", diff)
        check(p.fence_revision(diff["fence"]) == p.committed_revision(created),
              "the diff's fence is the revision after the commit", diff)
        _write(run, doc, [p.put_edit("l-1", ledger, {"name": "loc", "x": 1})])
        time.sleep(0.5)
        check(len(stream.diffs()) == 1, "a commit touching only a non-matching node yields no diff within 500 ms",
              stream.diffs())
        if p.NO_REMOVE:
            print(f"N/A   {p.name} query delete diff: {p.NO_REMOVE}")
            landed = 1
        else:
            _write(run, doc, [p.remove_edit("m-5")])
            diff = next_diff(2, "a delete yields a diff")
            check(diff.get("remove") == [actual["m-5"]] and diff.get("upsert") == [], "a delete yields remove", diff)
            landed = 2
        _write(run, doc, [p.put_edit("m-2", metric, {"name": "gone", "n": 10})])
        diff = next_diff(landed + 1, "a payload change leaving the filter yields a diff")
        check(diff.get("remove") == [actual["m-2"]], "a payload change that leaves the filter yields remove", diff)

        # 5. Undo restores the row; close resets to nothing. (An ingest
        # target's binding may re-run after the undo rolls its cursor back,
        # so the reset is the first reset diff, not the fifth diff.)
        reset_after = landed + 1
        if not check_history_refusal(run, doc):
            response = p.undo(wire, doc)
            check(response.get("ok") is True, "undo succeeds", response)
            diff = next_diff(landed + 2, "undo yields a diff")
            check(_ids(run, diff.get("upsert", [])) == ["m-2"]
                  and _at(diff["upsert"][0]["payload"], path("name")) == "loc", "undo restores the row", diff)
            reset_after += 1
        reset_fence = p.reset_session(wire, doc)
        diff = wait_for(lambda: [d for d in stream.diffs()[reset_after:] if d.get("reset")], 5,
                        "closing the document yields a reset diff", lambda: stream.events)[0]
        check(diff.get("fence") == reset_fence and isinstance(diff.get("rows"), list),
              "a session change resets to the new fence (or null when closed)", diff)
        if reset_fence is None:
            check(diff["rows"] == [], "closing resets to no rows", diff)
        else:
            expected = wire.ok(V.op("document.query"), loc)["result"]
            check(diff["rows"] == expected["rows"], "replacement resets to the new session rows", diff)
    finally:
        stream.close()


# --- replay, wire v2 §3 -----------------------------------------------------------


def _receipts(stream, count, claim):
    return [event for _, event in wait_for(lambda: len(stream.of("receipt")) >= count and stream.of("receipt"),
                                           5, claim, lambda: stream.events[-3:])]


def _resume(path, doc, after):
    stream = Stream(path, {"after": after, V.GS: [doc["id"]], "kinds": ["receipt"]})
    check(stream.response.get("ok") is True and isinstance(stream.response["result"].get("replayed"), int),
          f"events.subscribe {{after: {after}}} on the ring replies {{cursor, replayed}}", stream.response)
    return stream, stream.response["result"]


def replay(run):
    """wire v2 §3.3: events.subscribe {after} replays from the bounded ring."""
    path = run.socket_path
    doc = run.doc("replay")
    filtered = {V.GS: [doc["id"]], "kinds": ["receipt"]}
    # 1. Three commits seen live, then replayed after c0 byte-identically.
    first = Stream(path, filtered)
    c0 = first.response["result"]["cursor"]
    committed = [run.p.committed_revision(run.commit(doc, node_id)) for node_id in ("r1", "r2", "r3")]
    seen = _receipts(first, 3, "the first stream sees three receipts")
    check([event["detail"]["revision_after"] for event in seen[:3]] == committed
          and [event["detail"].get("revision", event["detail"]["revision_after"]) for event in seen[:3]] == committed,
          "receipt revisions are in the same wire projection as write replies", [seen[:3], committed])
    first.close()
    resumed, result = _resume(path, doc, c0)
    check(result["replayed"] == 3 and result["cursor"] >= seen[2]["cursor"],
          "a resume after c0 replays the three receipts and answers the newest cursor", {"result": result, "c0": c0})
    replayed = _receipts(resumed, 3, "the resumed stream delivers the replayed receipts")
    check(replayed[:3] == seen, "the replayed lines are the live lines, in order",
          {"live": seen, "replayed": replayed[:3]})
    # 2. A resume after r2 replays exactly r3.
    exact, exact_result = _resume(path, doc, seen[1]["cursor"])
    check(exact_result["replayed"] == 1 and _receipts(exact, 1, "r3 is replayed")[0] == seen[2],
          "a resume after r2's cursor replays exactly r3", {"result": exact_result, "events": exact.events})
    exact.close()
    run.commit(doc, "r4")
    live = _receipts(resumed, 4, "a commit after the replay arrives live on the same connection")
    check(live[3]["cursor"] > result["cursor"], "the live receipt follows the replay", live[3])
    resumed.close()
    # A resume at newest replays nothing and still goes live.
    newest = run.wire.ok("resync")["result"]["cursor"]
    current, result = _resume(path, doc, newest)
    check(result["replayed"] == 0, "a resume at the newest cursor replays nothing", result)
    run.commit(doc, "r5")
    arrived = _receipts(current, 1, "a resume at newest still delivers the next live receipt")
    check(arrived[0]["cursor"] > newest, "the delivered receipt is new", arrived)
    current.close()
    # 3. Off the ring: refused lag with details; the connection stays usable.
    wire = Wire(path)
    try:
        error = wire.refused("events.subscribe", {"after": newest + 1_000_000}, "lag", "a cursor ahead of the ring")
        details = error.get("details") or {}
        check(set(_detail_payload({"details": details})) == {"after", "oldest", "newest"} and details["after"] == newest + 1_000_000
              and details["oldest"] <= details["newest"], "a lag refusal names after, oldest and newest", error)
        check(wire.call("events.subscribe", {}).get("ok") is True,
              "the connection subscribes after a lag refusal (it stays open and unsubscribed)", None)
    finally:
        wire.sock.close()
    # 4. The declared bound: discovery's ring is the bound the kernel was composed with.
    ring = run.wire.ok(run.p.discover_op)["result"].get("ring")
    composed = dict(run.p.RING, per=V.DOC) if run.p.RING.get("per") == "document" else run.p.RING
    check(ring == composed, "discovery's ring is the bound the kernel was composed with",
          {"ring": ring, "composed": composed})
    # 5. Overflow: a stalled reader ends with lag {after}; resuming from it loses no receipt.
    probe = Stream(path)
    before = probe.response["result"]["cursor"]
    run.commit(doc, "probe")
    wait_for(lambda: probe.of("result.settled") or probe.of("ingest.settled"), 5,
             "the probe commit settles on the stream")
    # Every line one commit costs, including a target's follow-on lines (an
    # ingest target's other bindings): count once the stream is quiet.
    seen = -1
    while seen != len(probe.events):
        seen = len(probe.events)
        time.sleep(0.3)
    per_commit = sum(1 for _, line in probe.events if before < line["event"]["cursor"])
    probe.close()
    # Enough lines to overflow the 4096-line subscriber queue plus the socket buffers
    # (~1400 lines measured), few enough that the lines after the overflow (at most
    # 7000 - 4096) stay inside the 4096-line ring.
    commits = 7000 // per_commit
    head = {"id": doc["id"], "session": doc["session"], "revision": doc["revision"]}
    stalled = Stream(path, read=False)
    refused = run.p.pipeline(run, doc, head, commits)
    check(not refused, "every pipelined commit lands", refused[:2])
    stalled.start()
    wait_for(lambda: stalled.closed, 10, "the stalled subscriber gets lag and a close",
             lambda: {"events": len(stalled.events), "last": stalled.events[-1:]})
    lag = stalled.events[-1][1].get("event", {}) if stalled.events else {}
    check(lag.get("kind") == "lag" and isinstance(lag.get("after"), int),
          "the overflowed stream ends with a lag event carrying after", lag)
    recovered, result = _resume(path, doc, lag["after"])
    tail = _receipts(recovered, result["replayed"], "the resumed stream replays the receipts after the lag")
    recovered.close()
    early = [line["event"] for _, line in stalled.events
             if line.get("event", {}).get("kind") == "receipt" and line["event"].get(V.G) == doc["id"]]
    revisions = sorted(event["detail"]["revision_after"] for event in early + tail[:result["replayed"]])
    expected = list(range(head["revision"] + 1, head["revision"] + commits + 1))
    check(revisions == expected, "the stalled stream plus the resume hold every receipt once, with no resync",
          {"commits": commits, "got": len(revisions), "missing": sorted(set(expected) - set(revisions))[:5],
           "duplicated": len(revisions) - len(set(revisions))})


# --- restart, wire v2 §3.5 (K1–K4) ------------------------------------------------


# The classes that start their own host: N/A where the profile names none.
RESTART_CLASSES = ["restart"]


class Host:
    """A kernel process the suite owns, on its own socket and state."""

    def __init__(self, argv, log, env=None, profile=None):
        argv = list(argv) + (profile.host_flags(argv) if profile else V.host_flags(argv))
        with open(log, "a") as stderr:
            self.process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=stderr, text=True, env=env)
        ready = self.process.stdout.readline()
        if '"serving"' not in ready:
            self.stop()
            raise RuntimeError(f"{argv[0]} did not print its ready line: {ready!r}")

    def kill(self):
        """SIGKILL: no shutdown runs, so only what each commit wrote survives."""
        self.process.kill()
        self.process.wait()

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


def _incarnation_leg(run, path, at_least=0):
    """One process's leg: commit to the scratch document until the cursor
    reaches `at_least`, then resync and resume at the resync's own
    incarnation. Answers the resync result."""
    leg = Run(Wire(path), run.p, run.workdir, path)
    try:
        doc = leg.doc("restart")
        for n in range(50):
            leg.commit(doc, f"k{n}")
            result = leg.wire.ok("resync")["result"]
            if result["cursor"] >= at_least:
                break
        check(isinstance(result.get("host_incarnation"), int),
              "resync carries host_incarnation", sorted(result))
        incarnation = result["host_incarnation"]
        stream = Stream(path, {"after": result["cursor"], "incarnation": incarnation})
        stream.close()
        check(stream.response.get("ok") is True
              and stream.response["result"].get("host_incarnation") == incarnation,
              "events.subscribe {after, incarnation} at the current incarnation resumes, "
              "and its reply carries that host_incarnation", stream.response)
        return result
    finally:
        leg.wire.sock.close()


def restart(run):
    """wire v2 §3.5: a restarted kernel mints a new host_incarnation, and a
    resume naming the old one is refused lag although its cursor lies on the
    new process's ring."""
    binary = os.path.join(REPO, "target", "debug", run.p.host_binary)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it before the restart class")
    # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    work = tempfile.mkdtemp(prefix="cardo-restart.", dir="/tmp")
    host_socket = run.p.host_socket(work)
    argv = run.p.serve_argv(binary, host_socket, os.path.join(work, "state"))
    log = os.path.join(work, "host.log")
    try:
        with run.front(host_socket) as path:
            host = run.p.serve_host(argv, log)
            try:
                old = _incarnation_leg(run, path)
            finally:
                host.stop()
            host = run.p.serve_host(argv, log)
            try:
                new = _incarnation_leg(run, path, at_least=old["cursor"])
                check(new["host_incarnation"] != old["host_incarnation"],
                      "a restarted kernel mints a new host_incarnation", [old["host_incarnation"], new["host_incarnation"]])
                check(new["cursor"] >= old["cursor"],
                      "the old cursor lies on the new process's ring (the seq space restarted)",
                      [old["cursor"], new["cursor"]])
                wire = Wire(path)
                try:
                    stale = {"after": old["cursor"], "incarnation": old["host_incarnation"]}
                    error = wire.refused("events.subscribe", stale, "lag",
                                         "a resume that names the previous process's incarnation")
                    check(_detail_payload(error) == dict(stale, current_incarnation=new["host_incarnation"]),
                          "the incarnation lag names after, incarnation and current_incarnation", error)
                    resumed = wire.call("events.subscribe", {"after": old["cursor"],
                                                             "incarnation": new["host_incarnation"]})
                    check(resumed.get("ok") is True,
                          "the same connection resumes the same cursor at the current incarnation "
                          "(reusable, and only the incarnation refused it)", resumed)
                finally:
                    wire.sock.close()
                wire = Wire(path)
                try:
                    wire.refused("events.subscribe", {"incarnation": new["host_incarnation"]}, "invalid_argument",
                                 "an incarnation without after")
                finally:
                    wire.sock.close()
            finally:
                host.stop()
    finally:
        shutil.rmtree(work, ignore_errors=True)


# --- durable, wire v2 §3.7 (F5) ---------------------------------------------------

# The classes that serve their own host with a ledger source.
DURABLE_CLASSES = ["durable", "subscriptions"]
LEDGER = "proof"


def _ledger(binary, path, verb, value):
    """The product writing the host's ledger from another process."""
    done = subprocess.run([binary, "ledger", "--ledger", path, verb, str(value)],
                          capture_output=True, text=True, check=True)
    return json.loads(done.stdout)


def _rows(path, args, claim, timeout=30):
    """A ledger stream's reply, the row cursors before its caught_up, and the
    open stream."""
    stream = Stream(path, args)
    check(stream.response.get("ok") is True, claim, stream.response)
    wait_for(lambda: stream.of("caught_up"), timeout, f"{claim}: the stream reaches caught_up",
             lambda: {"events": len(stream.events), "last": stream.events[-1:]})
    rows = []
    for _, line in stream.events:
        event = line.get("event", {})
        if event.get("kind") == "caught_up":
            break
        rows.append(event.get("cursor"))
    return stream.response["result"], rows, stream


def durable(run):
    """wire v2 §3.7 (F5): a ledger source replays past the ring and across a
    restart from the ledger's own {incarnation, seq} cursor; the kernel's
    ring source still refuses lag."""
    binary = os.path.join(REPO, "target", "debug", run.p.host_binary)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it before the durable class")
    # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    work = tempfile.mkdtemp(prefix="cardo-durable.", dir="/tmp")
    host_socket = os.path.join(work, "host.sock")
    ledger = os.path.join(work, "ledger.sqlite")
    argv = run.p.serve_argv(binary, host_socket, os.path.join(work, "state")) + ["--ledger", ledger]
    log = os.path.join(work, "host.log")
    host = None
    try:
        with run.front(host_socket) as path:
            host = run.p.serve_host(argv, log)
            wire = Wire(path)
            try:
                result = wire.ok("registry.discover")["result"]
            finally:
                wire.sock.close()
            # 1. discovery declares both sources
            sources = result.get("sources")
            check(isinstance(sources, list) and [s.get("name") for s in sources] == sorted(s.get("name") for s in sources),
                  "discovery's sources is an array sorted by name", sources)
            named = _named(sources)
            check(named.get("kernel") == {"name": "kernel", "durability": "ring", "retention": result["ring"]},
                  "the kernel source is durability ring with the ring as its retention", named.get("kernel"))
            proof = named.get(LEDGER) or {}
            check(proof.get("durability") == "ledger" and isinstance(proof.get("retention", {}).get("description"), str)
                  and isinstance(proof.get("filter"), dict) and "kind" in proof["filter"],
                  "the proof source is durability ledger with a retention description and a filter schema", proof)
            # 2. off the ring: more rows than a ring lane holds replay from c0
            start = Stream(path, {"source": LEDGER})
            start.close()
            check(start.response.get("ok") is True, "a subscribe without after on a ledger source starts", start.response)
            c0, incarnation = start.response["result"]["cursor"], start.response["result"]["incarnation"]
            host_incarnation = start.response["result"]["host_incarnation"]
            seqs = _ledger(binary, ledger, "append", result["ring"]["events"] + 64)["seqs"]
            hole = seqs[len(seqs) // 2]
            _ledger(binary, ledger, "delete", hole)
            expected = [seq for seq in seqs if seq != hole]
            claim = "events.subscribe {source, after, incarnation} on a ledger source replays from the ledger"
            reply, rows, stream = _rows(path, {"source": LEDGER, "after": c0, "incarnation": incarnation}, claim)
            check(reply.get("cursor") == c0 and reply.get("incarnation") == incarnation,
                  "the resume reply answers its cursor and the ledger's incarnation", reply)
            check(rows == expected, "a resume off the ring replays every existing row once, in seq order, past the hole",
                  {"ring": result["ring"]["events"], "expected": len(expected), "got": len(rows),
                   "missing": sorted(set(expected) - set(rows))[:5], "duplicated": len(rows) - len(set(rows))})
            live = _ledger(binary, ledger, "append", 1)["seqs"][0]
            wait_for(lambda: any(e.get("cursor") == live for _, e in stream.of("ledger.row")), 10,
                     "a row appended after caught_up arrives live on the same connection")
            stream.close()
            expected.append(live)
            # 3. a resume after the i-th row replays exactly the rows after it
            middle = expected[100]
            _, rows, stream = _rows(path, {"source": LEDGER, "after": middle, "incarnation": incarnation},
                                    "a resume from the middle of the ledger")
            stream.close()
            check(rows == [seq for seq in expected if seq > middle],
                  "a resume after a row replays exactly the rows after it", {"after": middle, "got": len(rows)})
            # 4. across a restart, the ledger cursor still resumes
            host.stop()
            host = run.p.serve_host(argv, log)
            reply, rows, stream = _rows(path, {"source": LEDGER, "after": c0, "incarnation": incarnation},
                                        "a ledger resume after the host restarted")
            stream.close()
            check(reply.get("host_incarnation") != host_incarnation,
                  "the restarted host has a new host_incarnation", [host_incarnation, reply.get("host_incarnation")])
            check(rows == expected, "a ledger cursor from before the restart replays the same rows",
                  {"expected": len(expected), "got": len(rows)})
            # 5. refusals
            def lag(args, details, claim):
                wire = Wire(path)
                try:
                    error = wire.refused("events.subscribe", args, "lag", claim)
                    check(_detail_payload(error) == details, f"{claim}: lag details", error)
                    check(wire.call("events.subscribe", {"source": LEDGER}).get("ok") is True,
                          f"{claim}: the connection subscribes again", None)
                finally:
                    wire.sock.close()
            lag({"source": LEDGER, "after": c0, "incarnation": "not-" + incarnation},
                {"source": LEDGER, "after": c0, "incarnation": "not-" + incarnation,
                 "current_incarnation": incarnation}, "a resume at another ledger incarnation")
            ahead = expected[-1] + 1000
            lag({"source": LEDGER, "after": ahead, "incarnation": incarnation},
                {"source": LEDGER, "after": ahead, "head": expected[-1]}, "a resume ahead of the ledger's head")
            _ledger(binary, ledger, "prune", expected[10])
            lag({"source": LEDGER, "after": expected[5], "incarnation": incarnation},
                {"source": LEDGER, "after": expected[5], "floor": expected[10]}, "a resume below the ledger's floor")
            for args, code, claim in [
                ({"source": LEDGER, "after": c0}, "invalid_argument", "after without incarnation on a ledger source"),
                ({"source": LEDGER, V.GS: []}, "invalid_argument", "documents on a ledger source"),
                ({"source": "no-such-source"}, "source_unknown", "an unknown source"),
            ]:
                wire = Wire(path)
                try:
                    wire.refused("events.subscribe", args, code, claim)
                finally:
                    wire.sock.close()
            # 6. the kernel's ring source still refuses an off-ring cursor
            wire = Wire(path)
            try:
                newest = wire.ok("resync")["result"]["cursor"]
            finally:
                wire.sock.close()
            wire = Wire(path)
            try:
                error = wire.refused("events.subscribe", {"source": "kernel", "after": newest + 1_000_000}, "lag",
                                     "an off-ring cursor on the kernel's ring source")
                check(set(_detail_payload(error)) == {"after", "oldest", "newest"},
                      "the ring source's lag names after, oldest and newest", error)
            finally:
                wire.sock.close()
    finally:
        if host is not None:
            host.stop()
        shutil.rmtree(work, ignore_errors=True)


# --- subscriptions, spec 1 §7 (S6) ----------------------------------------------------

# The consumers `cardo-proof serve --ledger PATH --subscriptions` runs on its
# ledger: `proof.mirror` handles every row and is must-see; `proof.stall`
# refuses every proof.poison row, so it stalls there and retries. `proof.audit`
# is the dormant must-see consumer `cardo-proof ledger register` writes, with
# no driver.
MIRROR, STALL, AUDIT = "proof.mirror", "proof.stall", "proof.audit"
ENTRY_KEYS = {"consumer", "class", "source", "filter", "must_see", "mode", "state", "cursor", "head", "floor",
              "behind", "catch_up_target", "last_batch_at", "last_error", "retries", "resets", "uncertain",
              "holds_fence", "failure", "updated_at"}
FENCE_KEYS = {"incarnation", "seq", "holder", "holder_state", "as_of"}


def _status(path, consumer=None):
    wire = Wire(path)
    try:
        result = wire.ok("subscriptions.status", {"consumer": consumer} if consumer else {})["result"]
    finally:
        wire.sock.close()
    check(isinstance(result, dict) and isinstance(result.get("subscriptions"), list)
          and isinstance(result.get("fences"), dict),
          "subscriptions.status answers {subscriptions: [...], fences: {source: fence}}", result)
    return result


def _listeners(path, source):
    """Who listens to `source`, and how far behind: {consumer: entry}."""
    return {entry.get("consumer"): entry for entry in _status(path)["subscriptions"]
            if entry.get("source") == source}


def subscriptions(run):
    """spec 1 §7 (S6): discovery lists the cursored subscriptions and the
    live class's count; subscriptions.status answers who listens to a source
    and how far behind, shows a stalled handler's state, last error and
    retries, and shows a dormant must-see consumer as the fence holder."""
    binary = os.path.join(REPO, "target", "debug", run.p.host_binary)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it before the subscriptions class")
    # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    work = tempfile.mkdtemp(prefix="cardo-subs.", dir="/tmp")
    host_socket = os.path.join(work, "host.sock")
    ledger = os.path.join(work, "ledger.sqlite")
    argv = run.p.serve_argv(binary, host_socket, os.path.join(work, "state")) + ["--ledger", ledger,
                                                                                 "--subscriptions"]
    host = None
    try:
        with run.front(host_socket) as path:
            host = run.p.serve_host(argv, os.path.join(work, "host.log"))
            # 1. discovery lists each cursored subscription and the live count
            wire = Wire(path)
            try:
                result = wire.ok("registry.discover")["result"]
            finally:
                wire.sock.close()
            listed = result.get("subscriptions")
            check(isinstance(listed, list), "discovery carries subscriptions", sorted(result))
            cursored = _named([e for e in listed if e.get("class") == "cursored"], "consumer")
            for consumer, must_see in [(MIRROR, True), (STALL, False)]:
                entry = cursored.get(consumer)
                check(entry == {"consumer": consumer, "class": "cursored", "source": LEDGER, "filter": {},
                                "must_see": must_see, "mode": "db"},
                      f"discovery lists {consumer} as {{consumer, class, source, filter, must_see, mode}}", listed)
            live = [e for e in listed if e.get("class") == "live"]
            check(len(live) == 1 and set(live[0]) == {"class", "count"} and isinstance(live[0]["count"], int),
                  "discovery carries one {class: live, count} summary", listed)
            operations = _named(result["operations"])
            check(operations.get("subscriptions.status", {}).get("effect") == READ,
                  "subscriptions.status is a read built-in", operations.get("subscriptions.status"))

            def live_count():
                wire = Wire(path)
                try:
                    found = wire.ok("registry.discover")["result"]["subscriptions"]
                finally:
                    wire.sock.close()
                return next(e["count"] for e in found if e.get("class") == "live")
            before = live_count()
            stream = Stream(path, {"source": "kernel"})
            try:
                check(stream.response.get("ok") is True, "a kernel events.subscribe starts", stream.response)
                wait_for(lambda: live_count() == before + 1, 10,
                         "an open kernel stream counts in the live summary", lambda: [before, live_count()])
            finally:
                # The drain thread's file keeps the fd open past close().
                with contextlib.suppress(OSError):
                    stream.wire.sock.shutdown(socket.SHUT_RDWR)
                stream.close()
            # Closing the stream lowering `count` again is not graded: under load
            # the count can stay up past any bound (T-11440), so the check was
            # deleted as a flake (T-13549).
            # 2. who listens to the proof ledger, and how far behind: both at its head
            head = _ledger(binary, ledger, "append", 40)["seqs"][-1]

            def caught_up(consumer):
                entry = _listeners(path, LEDGER).get(consumer) or {}
                return (entry.get("cursor") or {}).get("seq") == head and entry.get("behind") == 0 \
                    and entry.get("head") == head and entry.get("state") == "waiting"
            for consumer in (MIRROR, STALL):
                wait_for(lambda: caught_up(consumer), 15,
                         f"{consumer} reports its cursor at the ledger's head, behind 0, waiting",
                         lambda: _listeners(path, LEDGER).get(consumer))
            listeners = _listeners(path, LEDGER)
            for consumer, entry in listeners.items():
                check(set(entry) == ENTRY_KEYS, f"{consumer}'s status entry carries every §7 key",
                      sorted(set(entry) ^ ENTRY_KEYS))
            mirror = listeners[MIRROR]
            check(mirror["holds_fence"] is True and listeners[STALL]["holds_fence"] is False,
                  "the must-see consumer at the fence holds it; the other does not", listeners)
            # The fence is the registry's cache of the C3 rows, read every poll.
            fence = wait_for(lambda: (lambda f: f.get("seq") == mirror["cursor"]["seq"] and f)(
                _status(path)["fences"].get(LEDGER) or {}), 10,
                "the ledger's fence reaches the running must-see consumer's cursor",
                lambda: _status(path)["fences"])
            check(set(fence) == FENCE_KEYS and fence["holder"] == MIRROR and fence["holder_state"] == "running"
                  and fence["incarnation"] == mirror["cursor"]["incarnation"] and isinstance(fence["as_of"], str),
                  "the ledger's fence names the running must-see consumer as its holder", fence)
            # 3. a stalled handler: state, last_error and retries, and how far behind
            poison = _ledger(binary, ledger, "poison", 1)["seqs"][0]
            head = _ledger(binary, ledger, "append", 5)["seqs"][-1]
            wait_for(lambda: caught_up(MIRROR), 15, "the mirror handles past the poison row",
                     lambda: _listeners(path, LEDGER).get(MIRROR))

            def stalled():
                entry = _status(path, STALL)["subscriptions"]
                return len(entry) == 1 and (entry[0].get("retries") or 0) >= 2 and entry[0]
            entry = wait_for(stalled, 15, "the stalled consumer retries the poison row",
                             lambda: _status(path, STALL))
            check(entry["consumer"] == STALL and entry["state"] == "backoff",
                  "a stalled handler shows state backoff", entry)
            error = entry.get("last_error") or {}
            check(error.get("code") == "proof_stalled" and str(poison) in error.get("message", "")
                  and isinstance(error.get("at"), str),
                  "a stalled handler shows its last error {code, message, at}", error)
            check(entry["cursor"]["seq"] == poison - 1 and entry["head"] == head
                  and entry["behind"] == head - (poison - 1),
                  "a stalled handler's cursor stops below the poison row and behind is head - seq",
                  {"poison": poison, "head": head, "entry": entry})
            # 4. a dormant must-see consumer holds the fence and shows as its holder
            audit = _ledger(binary, ledger, "register", AUDIT)

            def dormant():
                return (_listeners(path, LEDGER).get(AUDIT) or {}).get("state") == "dormant"
            wait_for(dormant, 15, "a must-see consumer with no running driver is listed dormant",
                     lambda: _listeners(path, LEDGER))
            entry = _listeners(path, LEDGER)[AUDIT]
            check(set(entry) == ENTRY_KEYS and entry["must_see"] is True and entry["cursor"] == audit["cursor"]
                  and isinstance(entry["updated_at"], str) and entry["holds_fence"] is True,
                  "the dormant entry carries its cursor, must_see and updated_at, and holds the fence", entry)
            fence = wait_for(lambda: (_status(path)["fences"].get(LEDGER) or {}).get("holder") == AUDIT
                             and _status(path)["fences"][LEDGER], 10,
                             "the dormant consumer becomes the fence holder", lambda: _status(path)["fences"])
            check(fence.get("holder") == AUDIT and fence.get("holder_state") == "dormant"
                  and fence.get("seq") == audit["cursor"]["seq"] and isinstance(fence.get("as_of"), str),
                  "the fence names the dormant consumer as its holder", fence)
            only = _status(path, AUDIT)["subscriptions"]
            check([e.get("consumer") for e in only] == [AUDIT],
                  "subscriptions.status {consumer} answers that consumer alone", only)
    finally:
        if host is not None:
            host.stop()
        shutil.rmtree(work, ignore_errors=True)



# --- cause, wire v2 §12 (D2) ------------------------------------------------------------

# The external-mode consumer `cardo-proof serve --ledger PATH --subscriptions`
# runs for D2: for each proof.cause row it creates `cause-<seq>` in the
# document the row names, through its KernelClient from perform, passing no
# cause.
CAUSE_KIND = "proof.cause"


def _caused(wire, op, args, cause):
    """A request with an envelope `cause`: {id, op, args, cause}."""
    wire.next_id += 1
    request_id = f"r-{wire.next_id}"
    response = wire.line(json.dumps({"id": request_id, "op": op, "args": args, "cause": cause}))
    check(response.get("id") == request_id, f"{op}: the response echoes the request id", response)
    return response


def _reads_back(path, cause, claim):
    """The ledger row a ledger-form cause names: the first row of a stream
    from seq - 1 in its incarnation must be that seq."""
    stream = Stream(path, {"source": cause["source"], "after": cause["seq"] - 1,
                           "incarnation": cause["incarnation"]})
    try:
        check(stream.response.get("ok") is True, f"{claim}: the cause's ledger resumes at seq - 1", stream.response)
        rows = wait_for(lambda: stream.of("ledger.row"), 10, f"{claim}: the cause's row streams",
                        lambda: stream.events[-3:])
        event = rows[0][1]
        check(event.get("cursor") == cause["seq"] and event.get("incarnation") == cause["incarnation"],
              f"{claim}: the cause reads back to its source event", {"cause": cause, "row": event})
        return event["row"]
    finally:
        stream.close()


def _receipt_event(stream, claim, match):
    """The first receipt event on `stream` whose detail `match` accepts."""
    return wait_for(lambda: next((e["detail"] for _, e in stream.of("receipt") if match(e.get("detail") or {})),
                                 None), 15, claim, lambda: stream.events[-3:])


def cause(run):
    """wire v2 §12 (D2): a cause the product supplies, or S3 fills in for a
    cursored handler, is carried on the receipt and on ingest.settled, and a
    ledger-form cause reads back to the ledger row it names."""
    binary = os.path.join(REPO, "target", "debug", run.p.host_binary)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it before the cause class")
    # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    work = tempfile.mkdtemp(prefix="cardo-cause.", dir="/tmp")
    host_socket = os.path.join(work, "host.sock")
    ledger = os.path.join(work, "ledger.sqlite")
    argv = run.p.serve_argv(binary, host_socket, os.path.join(work, "state")) + ["--ledger", ledger,
                                                                                 "--subscriptions"]
    host = stream = wire = None
    try:
        with run.front(host_socket) as path:
            host = run.p.serve_host(argv, os.path.join(work, "host.log"))
            wire = Wire(path)
            leg = Run(wire, run.p, run.workdir, path)
            doc = leg.doc("cause")
            stream = Stream(path, {V.GS: [doc["id"], SEATS_DOC], "kinds": ["receipt", "ingest.settled"]})
            check(stream.response.get("ok") is True, "a kernel stream for the document starts", stream.response)
            incarnation = Stream(path, {"source": LEDGER})
            incarnation.close()
            check(incarnation.response.get("ok") is True, "the proof ledger stream starts", incarnation.response)
            ledger_incarnation = incarnation.response["result"]["incarnation"]
            # 1. product-supplied, ledger form
            r = _ledger(binary, ledger, "append", 1)["seqs"][0]
            supplied = {"source": LEDGER, "incarnation": ledger_incarnation, "seq": r}
            response = _caused(wire, run.p.write_op, run.p.fenced(doc, {"edits": [run.p.new_edit("supplied")]}),
                               supplied)
            check(response.get("ok") is True, "a write with an envelope cause commits", response)
            doc["revision"] = run.p.committed_revision(response)
            check(response["receipt"].get("cause") == supplied,
                  "answers a receipt whose cause is that object", response["receipt"])
            receipt_id = response["receipt"]["receipt_id"]
            event = _receipt_event(stream, "the write's receipt event arrives",
                                   lambda d: d.get(V.G) == doc["id"] and d.get("receipt_id") == receipt_id)
            check(event.get("cause") == supplied, "the receipt event carries the cause under detail", event)
            _reads_back(path, supplied, "a product-supplied cause")
            # 2. product-supplied, other forms; none; not an object
            envelope = {"envelope_id": f"E-{os.getpid()}"}
            response = _caused(wire, run.p.write_op, run.p.fenced(doc, {"edits": [run.p.new_edit("enveloped")]}),
                               envelope)
            check(response.get("ok") is True and response["receipt"].get("cause") == envelope,
                  "a product-form cause rides the receipt verbatim", response)
            doc["revision"] = run.p.committed_revision(response)
            action = {"action_id": f"A-{os.getpid()}"}
            fenced = run.p.fenced(doc, {})
            response = _caused(wire, V.op("document.undo"), fenced, action)
            check(response.get("ok") is True and response.get("receipt", {}).get("cause") == action
                  and response["receipt"].get("kind") == "undo",
                  "document.undo carries its own command's cause on the undo receipt", response)
            doc["revision"] = run.p.committed_revision(response)
            response = _write(leg, doc, [run.p.new_edit("uncaused")])
            check("cause" not in response["receipt"], "a write without a cause answers a receipt without the key",
                  response["receipt"])
            response = _caused(wire, run.p.write_op, run.p.fenced(doc, {"edits": [run.p.new_edit("bad")]}), "x")
            check(response.get("ok") is False and response["error"].get("code") == "malformed_request",
                  "a cause that is not an object refuses malformed_request", response)
            # 3. an S3 handler's commit: proof.cause performs through the kernel
            s = _ledger(binary, ledger, "cause", doc["id"])["seqs"][0]
            event = _receipt_event(stream, f"proof.cause commits cause-{s} to the document",
                                   lambda d: f"cause-{s}" in (d.get("created") or []))
            filled = {"source": LEDGER, "incarnation": ledger_incarnation, "seq": s}
            check(event.get("cause") == filled,
                  "S3 fills the handler's receipt cause with the row it was performing", event)
            row = _reads_back(path, event["cause"], "an S3 handler's cause")
            check(row.get("kind") == CAUSE_KIND and (row.get("payload") or {}).get("document_id") == doc["id"],
                  "the S3 cause's row is the proof.cause row naming the document", row)
            # 4. ingest.settled: the seat projection's run carries its newest row
            wire.ok(V.op("document.open"), {V.G: SEATS_DOC, "durability": {"mode": "none"}, "rebuildable": True})
            wire.ok("ingest.attach", {V.G: SEATS_DOC, "binding": "seats", "operation": SEATS_OP,
                                      "config": {}, "interval_ms": 60000})
            _seats_caught_up(wire, ledger, "the seat projection bootstraps")
            head = _seats(binary, ledger, "put", "cause-seat", "live")["head"]
            wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
            status = _seats_caught_up(wire, ledger, "the seat projection replays the put")
            seats_cause = {"source": "seats", "incarnation": status["cursor"]["incarnation"], "seq": head}
            settled = wait_for(lambda: next((e["detail"] for _, e in stream.of("ingest.settled")
                                             if (e.get("detail") or {}).get("result") == "committed"
                                             and (e["detail"].get("cause") or {}).get("seq") == head), None),
                               15, "the replay's ingest.settled carries the newest applied row as its cause",
                               lambda: [e.get("detail") for _, e in stream.of("ingest.settled")][-3:])
            check(settled["cause"] == seats_cause,
                  "ingest.settled's cause is {source: seats, incarnation of the binding's cursor, seq: head}",
                  {"settled": settled, "expected": seats_cause})
            # Receipt ids are per document.
            receipt = _receipt_event(stream, "the run's receipt arrives",
                                     lambda d: d.get(V.G) == SEATS_DOC
                                     and d.get("receipt_id") == settled.get("receipt_id"))
            check(receipt.get("cause") == seats_cause, "the run's receipt carries the same cause", receipt)
    finally:
        for closing in (stream, wire):
            if closing is not None:
                with contextlib.suppress(OSError):
                    (closing.wire if isinstance(closing, Stream) else closing).sock.close()
        if host is not None:
            host.stop()
        shutil.rmtree(work, ignore_errors=True)


# It serves its own host with a ledger, as subscriptions does.
DURABLE_CLASSES.append("cause")
RED_CLASSES.append("cause")

# --- node_verbs, wire v2 §7 -----------------------------------------------------------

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
        if p.verb_type != "leaf":
            # A node is linked in every hierarchy, so a probe root: false type
            # lives only where the probe's are the only hierarchies; cardo-ui
            # proved root_not_allowed on its own tree above.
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


# The wire v2 classes graded only where discovery declares a generic type.
GENERIC_CLASSES = ["node_verbs"]


# --- refusal_detail, wire v2 §8 ------------------------------------------------------


def _violations(error, claim):
    violations = (error.get("details") or {}).get("violations")
    check(isinstance(violations, list) and violations
          and all(isinstance(v, dict) and isinstance(v.get("path"), str) and isinstance(v.get("rule"), str)
                  and isinstance(v.get("message"), str) and v["message"] for v in violations),
          f"{claim}: details.violations lists {{path, rule, message}}", error)
    if V.v3:
        # Protocol 3: every violation is {path, rule, message, fix}, fix one
        # sentence saying what to send instead ("" only from a provider).
        check(all(set(v) == {"path", "rule", "message", "fix"} and isinstance(v["fix"], str) for v in violations),
              f"{claim}: every violation is exactly {{path, rule, message, fix}} with a string fix", error)
    return violations


def _refused(run, doc, edits, claim, code=None):
    """A write of `edits` that must be refused, leaving the document as it was."""
    before = run.state(doc)
    response = run.p.write(run, doc, edits)
    check(response.get("ok") is False and (code is None or response["error"].get("code") == code),
          f"{claim}: refused{' ' + code if code else ''}", response)
    run.unchanged(doc, before, claim)
    return response["error"]


def _detail_payload(error):
    """Protocol 3 adds mandatory refusal diagnostics beside operation evidence."""
    details = error.get("details") or {}
    return {k: v for k, v in details.items() if not (V.v3 and k == "violations")}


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
    if V.v3:
        check((first["path"] == f"edits[1].payload.{field}" if create_supported else first["path"].endswith(f".{field}")) and first["rule"].startswith("schema/")
              and first["fix"] and "string" in first["fix"],
              "the violation's path names the edit index and field, its rule is schema/*, and its fix names the "
              "expected kind", first)
    else:
        check(first["path"] == f"edits[1].payload.{field}" and first["rule"].startswith("schema/")
              and isinstance(first.get("fix"), dict) and "expected" in first["fix"],
              "the violation's path names the edit index and field, its rule is schema/*, and it carries fix.expected",
              first)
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
    if V.v3:
        check(len(stale) == 1 and stale[0]["path"] == "target.fence.revision" and stale[0]["rule"] == "stale_revision"
              and str(doc["revision"]) in stale[0]["fix"],
              "stale_revision is one violation at target.fence.revision whose fix names the current revision", error)
    else:
        check(len(stale) == 1 and stale[0]["path"] == "target.fence.revision" and stale[0]["rule"] == "stale_revision"
              and stale[0].get("fix") == {"use": doc["revision"]},
              "stale_revision is one violation at target.fence.revision with fix.use the current revision", error)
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
        if V.v3:
            check(conflict["rule"] == "natural_key_conflict" and len(existing) == 1 and existing[0] in conflict["fix"],
                  "natural_key_conflict's fix names the existing node id", {"error": error, "held": existing})
        else:
            check(conflict["rule"] == "natural_key_conflict" and existing == [conflict.get("fix", {}).get("use")]
                  and conflict["fix"].get("key") == {field: key},
                  "natural_key_conflict's fix carries the key and the existing node id", {"error": error, "held": existing})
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
    if V.v3:
        _violations(response["error"], "a malformed line carries the one refusal shape")
    else:
        check(response.get("ok") is False and response["error"] == dict(response["error"], details={}),
              "a malformed line still refuses with details {}", response)
    for earlier in (envelope, fence):
        earlier(run)


# --- resources, wire v2 §18 (docs/cardo-wire-v2.md) ------------------------------------

ATTACH_CLASSES = ["resources"]
ATTACH_KEYS = {"transport", "revision", "descriptor", "handshake"}
DESCRIPTOR_KEYS = {"socket", "target", "mode", "argv", "label"}
ATTACH_MODES = {"read-only", "normal", "take-control"}
# HRCMac's TmuxAttachCommand.forbiddenTokens, verbatim: detaching other
# clients, destroying the lease, mutating shared tmux state.
FORBIDDEN_TOKENS = {
    "-d", "-D",
    "kill-session", "kill-server",
    "kill-window", "kill-pane",
    "detach-client",
    "set-option", "set", "setw",
    "set-window-option", "set-hook",
    "respawn-pane", "respawn-window",
}


def attachable_types(run):
    """The node types a kernel declares attachable. None means the resources
    class is N/A, derived from discovery like client_write_ops."""
    types = run.wire.ok("registry.discover")["result"].get("node_types", [])
    return sorted(t["name"] for t in types if isinstance(t, dict) and t.get("attachable"))


def _target_well_formed(target):
    """TmuxAttachCommand.validateTarget: <session>:<window>, neither empty. A
    bare session lands on whatever window is active (the blank broker)."""
    session, colon, window = target.partition(":") if isinstance(target, str) else ("", "", "")
    return bool(colon and session and window)


def check_descriptor(descriptor):
    """A tmux-attach descriptor validates as TmuxAttachCommand.argv does in
    local mode, plus §18's -t == target and the mode enum."""
    check(isinstance(descriptor, dict) and set(descriptor) <= DESCRIPTOR_KEYS
          and {"socket", "target", "mode"} <= set(descriptor),
          "the descriptor is {socket, target, mode, argv?, label?}", descriptor)
    socket_path, target = descriptor["socket"], descriptor["target"]
    check(isinstance(socket_path, str) and socket_path, "the descriptor's socket is non-empty", descriptor)
    check(_target_well_formed(target), f"the descriptor's target {target!r} is <session>:<window>", descriptor)
    check(descriptor["mode"] in ATTACH_MODES, f"the descriptor's mode is one of {sorted(ATTACH_MODES)}", descriptor)
    check(isinstance(descriptor.get("label", ""), str), "the descriptor's label is a string", descriptor)
    argv = descriptor.get("argv")
    if argv is None:
        return
    check(isinstance(argv, list) and argv and all(isinstance(token, str) for token in argv),
          "the descriptor's argv is a non-empty list of strings", descriptor)
    executable = argv[0]
    check(os.path.isabs(executable) and os.path.basename(executable) == "tmux"
          and os.path.isfile(executable) and os.access(executable, os.X_OK),
          "argv[0] is an executable absolute path ending in /tmux", argv)
    forbidden = sorted(FORBIDDEN_TOKENS.intersection(argv))
    check(not forbidden, f"argv carries no forbidden token ({forbidden})", argv)
    check("attach-session" in argv or "attach" in argv, "argv carries an attach verb", argv)
    at = argv.index("-S") if "-S" in argv else -1
    check(at >= 0 and at + 1 < len(argv) and argv[at + 1] == socket_path, "argv's -S names the descriptor's socket",
          {"argv": argv, "socket": socket_path})
    at = argv.index("-t") if "-t" in argv else -1
    check(at >= 0 and at + 1 < len(argv) and _target_well_formed(argv[at + 1]),
          "argv carries -t <session>:<window>", argv)
    check(argv[at + 1] == target, "argv's -t names the descriptor's target", {"argv": argv, "target": target})


def _tmux(tmux, socket_path, *args):
    return subprocess.run([tmux, "-S", socket_path, *args], capture_output=True, text=True, timeout=10)


def _attach(run, doc, node_id, **extra):
    """A resource.attach that must answer; answers its result."""
    response = run.wire.call("resource.attach", dict(extra, **{V.G: doc["id"]}, id=node_id))
    check(response.get("ok") is True and "receipt" not in response,
          "resource.attach answers without a receipt (effect read)", response)
    return response["result"]


def _not_attachable(run, doc):
    plain = run.p.plain_node(run, doc)
    if plain is None:
        print(f"N/A   {run.p.name} resources plain-node refusal: no generic type or profile plain_node fixture")
        return
    run.wire.refused("resource.attach", {V.G: doc["id"], "id": plain}, "not_attachable",
                     "resource.attach on a type that declares no attachable")


def resources(run):
    p, wire = run.p, run.wire
    # 1. discovery: the attachable declaration, the built-in and its errors
    result = _discover(run)
    types = _named(result["node_types"])
    check(p.attach_type in attachable_types(run), "the profile's attach type is declared attachable",
          attachable_types(run))
    for name in attachable_types(run):
        attachable = types[name]["attachable"]
        check(isinstance(attachable, dict) and set(attachable) == {"transport", "fence"}
              and attachable["transport"] == "tmux-attach" and isinstance(attachable["fence"], list)
              and all(isinstance(field, str) for field in attachable["fence"]),
              f"{name}'s attachable is {{transport: tmux-attach, fence: [fields]}}", attachable)
    op = _named(result["operations"]).get("resource.attach", {})
    check(op.get("provider") == "cardo" and (op.get("fences_on"), op.get("effect")) == (V.DOC, READ),
          "resource.attach is discovered under cardo, fences_on document, effect read", op)
    errors = _named(result["errors"], "code")
    for code in ("not_attachable", "resource_unavailable"):
        check(errors.get(code, {}).get("provider") == "cardo", f"{code} is a base-provider error", sorted(errors))
    # canvas-stream is reserved: named, refused at enable
    canvas = {"provider": "wiresuite-canvas", "version": "1", "node_types": [{
        "name": "wiresuite-canvas.page", "schema_version": 1, "root": True,
        "payload": {"kind": "object", "fields": {}}, "attachable": {"transport": "canvas-stream", "fence": []}}]}
    wire.call("registry.disable", {"provider": "wiresuite-canvas"})  # a crashed earlier run may have left it
    error = wire.refused("registry.enable", canvas, "activation_refused", "a canvas-stream attachable")
    check("transport_unsupported" in json.dumps(error), "the refusal names rule transport_unsupported", error)

    if not p.owns_terminal:
        # The steps that need no terminal: an attachable row with nothing
        # behind it is unavailable, and a plain node is not attachable.
        doc = run.doc("resources")
        node_id = p.attach_node(run, doc, "term-1", None, None, None)
        before = _nodes(run, doc)
        error = wire.refused("resource.attach", {V.G: doc["id"], "id": node_id}, "resource_unavailable",
                             "resource.attach on an attachable row with no terminal behind it")
        check(error["details"].get("reason") == "ended", "resource_unavailable's details.reason is ended", error)
        check(_nodes(run, doc) == before, "resource.attach changes nothing (session, revision, nodes)", None)
        _not_attachable(run, doc)
        print(f"      {p.name} resources: descriptor, modes, respawn revision and ended window skipped: {p.NO_TERMINAL}")
        return
    tmux = shutil.which("tmux")
    check(tmux is not None, "tmux is on the suite's PATH (the class starts its own server)", None)
    # Short, under the AF_UNIX path limit whatever the workdir.
    scratch = tempfile.mkdtemp(prefix="ws-tmux-", dir="/tmp")
    socket_path, session, window = os.path.join(scratch, "t.sock"), "wiresuite", "main"
    started = _tmux(tmux, socket_path, "new-session", "-d", "-s", session, "-n", window)
    check(started.returncode == 0, "the suite's tmux server starts", started.stderr)
    try:
        doc = run.doc("resources")
        node_id = p.attach_node(run, doc, "term-1", socket_path, session, window)
        # 2. the descriptor validates, names the suite's window, and resolves
        before = _nodes(run, doc)
        answer = _attach(run, doc, node_id)
        check(set(answer) <= ATTACH_KEYS and {"transport", "revision", "descriptor"} <= set(answer),
              "resource.attach answers {transport, revision, descriptor, handshake?}", answer)
        check(answer["transport"] == "tmux-attach", "the answer's transport is the type's", answer)
        node = before[2][node_id]
        check(answer["revision"] == node["updated_revision"], "the answer's revision is the node's updated_revision",
              {"answer": answer["revision"], "node": node["updated_revision"]})
        descriptor = answer["descriptor"]
        check_descriptor(descriptor)
        # The suite's own window, or the product's own record of the window
        # it owns (HRC's broker allocates the tmux window it presents).
        owned = p.attach_window(run, doc, node_id, socket_path, session, window)
        check((descriptor["socket"], descriptor["target"]) == owned,
              "the descriptor names the node's server and window (the suite's own, or the product's record)",
              {"descriptor": descriptor, "window": owned})
        check(descriptor["mode"] == "read-only", "an attach without mode is read-only", descriptor)
        live = _tmux(tmux, descriptor["socket"], "has-session", "-t", descriptor["target"])
        check(live.returncode == 0, "the descriptor's target resolves on its socket", live.stderr)
        check(_nodes(run, doc) == before, "resource.attach changes nothing (session, revision, nodes)", None)
        handshake = answer.get("handshake")
        if handshake is not None:
            operations = _named(result["operations"])
            check(isinstance(handshake, dict) and {"begin", "end"} <= set(handshake) <= {"begin", "end", "args"}
                  and all(operations.get(handshake[k], {}).get("fences_on") == NONE for k in ("begin", "end")),
                  "a handshake names two discovered fences_on none ops", {"handshake": handshake})
        normal = _attach(run, doc, node_id, mode="normal")["descriptor"]
        check_descriptor(normal)
        check(normal["mode"] == "normal", "an attach asking mode normal answers it", normal)
        # 3. a fence-field change answers a new revision
        p.attach_respawn(run, doc, node_id)
        again = _attach(run, doc, node_id)
        check(again["revision"] > answer["revision"] and again["revision"] == doc["revision"],
              "after a commit changing a fence field, resource.attach answers the new revision",
              {"first": answer["revision"], "again": again["revision"], "document": doc["revision"]})
        check_descriptor(again["descriptor"])
        # 4. a node of a type with no attachable refuses not_attachable
        _not_attachable(run, doc)
        # 5. an ended window refuses resource_unavailable {reason: ended}
        ended_socket, ended_target = p.attach_window(run, doc, node_id, socket_path, session, window)
        _tmux(tmux, ended_socket, "kill-session", "-t", ended_target.partition(":")[0])
        error = wire.refused("resource.attach", {V.G: doc["id"], "id": node_id}, "resource_unavailable",
                             "resource.attach on an ended window")
        check(error["details"].get("reason") == "ended", "resource_unavailable's details.reason is ended", error)
    finally:
        _tmux(tmux, socket_path, "kill-server")
        shutil.rmtree(scratch, ignore_errors=True)




# --- idempotency, wire v2 §10 (F6) ---------------------------------------------------

IDEMPOTENCY_CLASSES = ["idempotency"]


def idempotent_ops(run):
    """Non-built-in operations whose discovery entry declares idempotency."""
    return {op["name"]: op["idempotency"] for op in _discover(run)["operations"]
            if op.get("provider") != "cardo" and op.get("idempotency")}


def _held(run, op, args):
    """Sends `op` on its own connection without waiting; join() answers the reply."""
    answer = {}

    def send():
        wire = Wire(run.socket_path)
        try:
            answer["response"] = wire.call(op, args)
        finally:
            wire.sock.close()
    thread = threading.Thread(target=send)
    thread.start()

    def join():
        thread.join(timeout=30)
        check("response" in answer, f"the held {op} call answered", args)
        return answer["response"]
    return join


def idempotency(run):
    """Wire v2 §10 on every declared keyed operation, through the profile's
    keyed cases (cardo.wire-shared-profiles-v1). The reference case keeps
    its predicates; a product case's rows are observed, never stipulated."""
    p = run.p
    declared = idempotent_ops(run)
    operations = _named(_discover(run)["operations"])
    try:
        cases, missing = p.keyed_cases(run), None
    except Exception as error:  # a planning failure is a red I1, never an empty report
        cases, missing = {}, error
    reference = bool(cases) and all(isinstance(c, ReferenceStamp) and c.attribution == "reference"
                                    for c in cases.values())
    own = "reference" if reference else "product"
    rows = [("I1", {"attribution": own})]
    for op in sorted(declared):
        case = cases.get(op)
        meta = {"attribution": own, "operation": op, "kind": getattr(case, "kind", None)}
        contract = REVIEWED_ROWS.get(op, frozenset()) | frozenset(getattr(case, "contract_rows", ()))
        # The reference worker holds by hold_ms; a product's held rows follow
        # its discovered holds (unknown metadata is planned, then red).
        holds = reference or operations.get(op, {}).get("holds") is not False
        wanted = (["I2", "I3.cutoff"] if holds else []) + (["I3.ordinary"] if "I3.ordinary" in contract else [])
        wanted += ["I4"] + (["I4o"] if "I4o" in contract else []) + (["I5"] if holds else [])
        wanted += [] if reference else ["I6p"]
        rows += [(f"{row}[{op}]", meta) for row in wanted]
    rows += [("I6", {"attribution": own, "operation": "nvext.stamp", "kind": "worker"})] if reference else \
        [("I6n", {"attribution": "neutral", "operation": "nvext.stamp", "kind": "worker", "host": "neutral"})]
    plan = Plan(run, "idempotency", rows)
    try:
        with plan.row("I1", "every declared keyed operation has a case with its exact declaration"):
            if missing is not None:
                raise missing
            for op, case in sorted(cases.items()):
                check(op in declared, "the profile's keyed operation is declared idempotent in discovery",
                      {"op": op, "declared": declared})
            for op in sorted(declared):
                if op not in cases:
                    raise MissingHook(p, "keyed_cases", f"no case for the declared keyed operation {op}")
                case = cases[op]
                _on_host(run, case)
                # 1. discovery reports the declaration with its horizon; built-ins carry null
                check(declared[op] == case.declaration, f"{op} declares idempotency {case.declaration}", declared[op])
                unknown = frozenset(case.contract_rows) - CONTRACT_ROWS
                check(not unknown, f"{op}: the case's contract rows are known rows", sorted(unknown))
            for canonical, (name, *_rest) in p.builtin_operations().items():
                check(operations[name].get("idempotency", "absent") is None, f"built-in {name} carries idempotency: null",
                      operations[name])
        for op in sorted(declared):
            _keyed_rows(run, plan, op, cases[op], declared[op], operations[op], reference, cases)
        if reference:
            _keyed_horizon(run, plan, "I6", cases["nvext.stamp"])
        else:
            with plan.row("I6n", "the unchanged expiry mechanics, on an attested neutral host") as seen:
                with neutral_host(run) as neutral:
                    seen["attestation"] = run.report.host_record("neutral").get("attestation")
                    _keyed_horizon(neutral, None, None, ReferenceStamp(neutral.p, neutral))
    finally:
        plan.close()


def _keyed_horizon(run, plan, row, case):
    """6. a done key is dropped past its declared horizon (the reference
    mechanics: a 1 s declaration, then the same key performs again)."""
    op, stem = case.operation, f"stamp-{os.getpid()}-{run.count}"
    with plan.row(row, "a key past its horizon performs again") if plan else contextlib.nullcontext():
        with case.horizon(run, 1):
            args = case.call(run, f"{stem}-horizon")
            run.wire.ok(op, args)
            time.sleep(1.3)
            run.wire.ok(op, case.call(run, f"{stem}-horizon", args[case.declaration["field"]]))
            check(case.stamps(run, f"{stem}-horizon") == [f"{stem}-horizon-1", f"{stem}-horizon-2"],
                  "a key past its horizon performs again", case.stamps(run, f"{stem}-horizon"))


def _replays(response, first):
    """The complete first result, and no receipt: a replay commits nothing (§10, I3)."""
    return response.get("ok") is True and response.get("result") == first.get("result") and "receipt" not in response


def _key_of(case, field, args):
    key = args.get(field) if isinstance(args, dict) else None
    check(isinstance(key, str) and key != "", f"{case.operation}: the request carries its declared key field {field}",
          args)
    return key


def _landed(run, case, stem, before, count, claim):
    after = case.effects(run, stem)
    landed = case.landed(run, before, after)
    check(landed == count, claim, {"before": before, "after": after, "landed": landed, "expected": count})
    return after


def _settles(run, case, op, field, key, error, stem, seen):
    """§2.5's key consequence of an observed refusal: effect unknown leaves
    the key uncertain; any other refusal releases it, and a corrected
    current-state call under that same key lands once."""
    effect = (error.get("details") or {}).get("effect")
    seen.update(code=error.get("code"), effect=effect)
    before = case.effects(run, stem)
    resend = case.call(run, stem, key=key)
    check(_key_of(case, field, resend) == key, f"{op}: the corrected request keeps the same key", resend)
    if effect == "unknown":
        refused = run.wire.refused(op, resend, "idempotency_uncertain", "a same-key resend after an effect-unknown refusal")
        check(_detail_payload(refused) == {"operation": op, "key": key},
              "the uncertain refusal names the operation and key", refused)
        _landed(run, case, stem, before, 0, "a same-key resend of an uncertain key lands nothing")
        seen["key"] = "uncertain"
        return
    response = run.wire.call(op, resend)
    check(response.get("ok") is True, "a corrected current-state call under the released key lands", response)
    _landed(run, case, stem, before, 1, "the released key's corrected call lands exactly once")
    seen["key"] = "released"


def _keyed_rows(run, plan, op, case, declaration, entry, reference, cases):
    """Rows I2-I5 (and I6p) for one keyed case, in the reference order."""
    field = declaration["field"]
    run.count += 1
    stem = f"stamp-{os.getpid()}-{run.count}" if reference else f"{op.replace('.', '-')}-{os.getpid()}-{run.count}"
    holds = f"I2[{op}]" in plan.rows
    state = {}
    if holds:
        # 2. a real registry generation move cuts the held call off; nothing lands
        with plan.row(f"I2[{op}]", "a held keyed call cut off by a real generation move refuses and lands nothing") as seen:
            if not reference:
                check(entry.get("holds") is True, f"discovery states {op} holds", entry)
            args = case.call(run, stem, hold=2)
            key = _key_of(case, field, args)
            before = run.state(case.doc) if reference else case.effects(run, stem)
            held = case.hold(run, args)
            generation = _discover(run).get("generation")
            case.cutoff(run)
            moved = _discover(run).get("generation")
            seen["generation"] = [generation, moved]
            response = case.release(run, held)
            if reference:
                check(response.get("ok") is False and response["error"].get("code") == "registry_generation_moved",
                      "a call cut off by a provider reload refuses registry_generation_moved", response)
                run.unchanged(case.doc, before, "a call cut off by a reload")
            else:
                check(moved != generation, "the cutoff moved the registry generation", seen["generation"])
                check(response.get("ok") is False, "a call cut off by a generation move refuses", response)
                seen.update(code=response["error"].get("code"), effect=(response["error"].get("details") or {}).get("effect"))
                _landed(run, case, stem, before, 0, "the cut-off call landed no effect")
            state.update(args=args, key=key, before=before, cutoff=response)
        # 3. the cutoff's key consequence
        with plan.row(f"I3.cutoff[{op}]", "the cutoff refusal's observed key settlement") as seen:
            if reference:
                before, args = state["before"], state["args"]
                first = run.wire.call(op, args)
                check(first.get("ok") is True, "the resend under the same key lands", first)
                landed = run.state(case.doc)
                check(landed[1] == before[1] + 1 and case.stamps(run, stem) == [f"{stem}-1"],
                      "the resend moved the revision by one and stamped one node",
                      {"before": before[1], "after": landed[1], "stamps": case.stamps(run, stem)})
                state.update(first=first, landed=landed)
            else:
                _settles(run, case, op, field, state["key"], state["cutoff"]["error"], stem, seen)
    if f"I3.ordinary[{op}]" in plan.rows:
        with plan.row(f"I3.ordinary[{op}]", "an ordinary returned refusal releases its key") as seen:
            ordinary = f"{stem}-ordinary"
            key = f"key-{uuid.uuid4()}"
            args = case.ordinary_refusal(run, ordinary, key)
            check(_key_of(case, field, args) == key, f"{op}: the ordinary refusal's request carries the key", args)
            before = case.effects(run, ordinary)
            response = run.wire.call(op, args)
            check(response.get("ok") is False, "the ordinary request is refused", response)
            check((response["error"].get("details") or {}).get("effect") != "unknown",
                  "an ordinary refusal is not effect-unknown", response)
            _landed(run, case, ordinary, before, 0, "the ordinary refusal landed no effect")
            _settles(run, case, op, field, key, response["error"], ordinary, seen)
            check(seen["key"] == "released", "the ordinary refusal released its key", seen)
    with plan.row(f"I4[{op}]", "same-key resends answer the complete first result with no receipt") as seen:
        if reference:
            # 4. a client that lost the reply refreshes its fence and resends under the
            # same key: the call landed once, and the resend answers the stored result
            args, first, landed = state["args"], state["first"], state["landed"]
            refreshed = case.call(run, stem, args[field], hold=2)
            again = run.wire.call(op, refreshed)
            after = run.state(case.doc)
            check(after[1] == landed[1] and case.stamps(run, stem) == [f"{stem}-1"],
                  "the call landed once: a resend under the same key at the current fence moves nothing",
                  {"revision": [landed[1], after[1]], "stamps": case.stamps(run, stem), "resend": again})
            check(_replays(again, first), "the resend answers the stored result, with no receipt",
                  {"first": first, "resend": again})
            # ... and so does the original request, whose fence the landing made stale
            replay = run.wire.call(op, args)
            check(_replays(replay, first), "a replay at the stale fence answers the stored result",
                  {"first": first, "replay": replay})
            run.unchanged(case.doc, after, "a replay under a done key")
        else:
            replay_stem = f"{stem}-replay"
            before = case.effects(run, replay_stem)
            args = case.call(run, replay_stem)
            key = _key_of(case, field, args)
            first = run.wire.call(op, args)
            check(first.get("ok") is True, "the first keyed call lands", first)
            landed = _landed(run, case, replay_stem, before, 1, "the first keyed call lands exactly one effect")
            refreshed = case.call(run, replay_stem, key=key)
            if refreshed == args:
                case.drift(run, replay_stem)
                refreshed = case.call(run, replay_stem, key=key)
                check(refreshed != args, "a visible state drift leaves the original request stale",
                      {"original": args, "refreshed": refreshed})
                landed = case.effects(run, replay_stem)
            check(_key_of(case, field, refreshed) == key, "the refreshed request keeps the same key", refreshed)
            again = run.wire.call(op, refreshed)
            check(_replays(again, first), "the refreshed same-key resend answers the complete first result, with no receipt",
                  {"first": first, "resend": again})
            replay = run.wire.call(op, args)
            check(_replays(replay, first), "the original stale request answers the complete first result, with no receipt",
                  {"first": first, "replay": replay})
            _landed(run, case, replay_stem, landed, 0, "replays land no further effect")
            seen["first"] = first.get("result")
            state.update(replay_stem=replay_stem, replay_before=before)
            if f"I4o[{op}]" not in plan.rows:
                check(case.finish(run) == [], f"{op}: an outer call needs the planned I4o row", op)
    if f"I4o[{op}]" in plan.rows:
        with plan.row(f"I4o[{op}]", "the writer's associated outer call keeps its truthful terminal") as seen:
            outer = case.finish(run)
            check(isinstance(outer, list) and outer, "the reviewed writer case returns its associated outer call", outer)
            for call in outer:
                check(isinstance(call, dict) and {"operation", "args", "response"} <= set(call),
                      "an outer call reports its operation, args and response", call)
            # Before any consequence runs: the writer and its outer calls together
            # landed exactly one source effect.
            _landed(run, case, state["replay_stem"], state["replay_before"], 1,
                    "the writer case landed exactly one source effect in total")
            seen["outer"] = []
            for index, call in enumerate(outer):
                outer_op, response = call["operation"], call["response"]
                outer_case = cases.get(outer_op)
                if outer_case is None:
                    raise MissingHook(run.p, "keyed_cases", f"no case for the outer operation {outer_op}")
                field = _declared_field(run, outer_op)
                outer_key = _key_of(outer_case, field, call["args"])
                outer_stem = f"{state['replay_stem']}-outer-{index}"
                observed = {"operation": outer_op, "ok": response.get("ok"),
                            "code": (response.get("error") or {}).get("code"),
                            "effect": ((response.get("error") or {}).get("details") or {}).get("effect")}
                if response.get("ok") is True:
                    # A successful outer terminal: the same request replays its
                    # complete first result with no receipt and lands nothing.
                    before = outer_case.effects(run, outer_stem)
                    again = run.wire.call(outer_op, call["args"])
                    check(_replays(again, response), "a same-key resend of the successful outer call answers its "
                          "complete first result, with no receipt", {"first": response, "resend": again})
                    _landed(run, outer_case, outer_stem, before, 0, "the outer replay lands no effect")
                    observed["consequence"] = "replayed"
                else:
                    # A refused outer terminal follows the settlement rule through
                    # the outer operation's own case.
                    settled = {}
                    _settles(run, outer_case, outer_op, field, outer_key, response["error"], outer_stem, settled)
                    observed["consequence"] = settled["key"]
                seen["outer"].append(observed)
    if holds:
        # 5. a key a live call holds refuses idempotency_in_flight
        with plan.row(f"I5[{op}]", "a live key refuses idempotency_in_flight, then lands once") as seen:
            live = f"{stem}-live"
            args = case.call(run, live, hold=1)
            key = _key_of(case, field, args)
            before = case.effects(run, live)
            held = case.hold(run, args)
            error = run.wire.refused(op, args, "idempotency_in_flight", "a resend while its key is live")
            check(_detail_payload(error) == {"operation": op, "key": key},
                  "the in-flight refusal names the operation and key", error)
            response = case.release(run, held)
            if reference:
                check(response.get("ok") is True and case.stamps(run, live) == [f"{live}-1"],
                      "the live call then lands once", {"response": response, "stamps": case.stamps(run, live)})
            else:
                check(response.get("ok") is True, "the live call then lands", response)
                _landed(run, case, live, before, 1, "the live call then lands once")
    if f"I6p[{op}]" in plan.rows:
        with plan.row(f"I6p[{op}]", "retention declared and a retained replay answered; "
                                    "expiry is not graded on this product"):
            check(idempotent_ops(run).get(op, {}).get("horizon_s") == case.declaration.get("horizon_s"),
                  f"{op} declares its reviewed retention horizon", case.declaration)
            check(plan.green(f"I4[{op}]"), f"{op}: a retained replay answered (I4)", plan.status)


def _declared_field(run, op):
    declaration = idempotent_ops(run).get(op)
    check(isinstance(declaration, dict) and "field" in declaration, f"{op} declares its idempotency key", declaration)
    return declaration["field"]


V2_CLASSES = [query, replay, restart, durable, subscriptions, cause, node_verbs, refusal_detail, resources,
              idempotency]


# --- ingest class (cardo-proof, ingest v1 §12) -----------------------------------------


class Stream:
    """An events.subscribe connection. A thread drains it, stamping each line
    with its arrival time, unless it is opened stopped."""

    def __init__(self, path, args=None, read=True, op="events.subscribe", owner=None):
        # Protocol 3 names the owner on the subscribe itself (wire v3).
        self.wire = Wire(path, owner=owner if V.v3 else None)
        if owner is not None and not V.v3:
            self.wire.ok("owner.select", {"name": owner})
        self.response = self.wire.call(op, args or {})
        self.wire.sock.settimeout(None)
        self.events, self.closed = [], False
        self.thread = None
        if read:
            self.start()

    def start(self):
        def drain():
            try:
                for text in self.wire.file:
                    self.events.append((now_ms(), Wire.observe(json.loads(text))))
            except (OSError, ValueError):
                pass
            self.closed = True
        if self.thread is not None:
            raise RuntimeError("stream drain already started")
        self.thread = threading.Thread(target=drain, daemon=True)
        self.thread.start()

    def diffs(self):
        return [line["diff"] for _, line in self.events if "diff" in line]

    def of(self, kind):
        return [(at, line["event"]) for at, line in self.events if line.get("event", {}).get("kind") == kind]

    def close(self):
        # makefile and the reader both retain the descriptor. Shutdown wakes
        # a blocked drain before close waits for its file lock.
        try:
            self.wire.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.wire.file.close()
        self.wire.sock.close()
        if self.thread is not None:
            self.thread.join(timeout=5)
            if self.thread.is_alive():
                raise RuntimeError("stream drain did not stop after shutdown")
        self.closed = True


def now_ms():
    return time.time() * 1000.0


def up(key, value=None, **extra):
    line = {"op": "upsert", "key": key, **extra}
    if value is not None:
        line["value"] = value
    return line


def rm(key):
    return {"op": "remove", "key": key}


class Ingest:
    """Shared steps for the ingest checks. Every binding tails a JSON Lines
    file through nvingest.tail; each check uses its own document."""

    NVINGEST = {
        "provider": "nvingest",
        "version": "1",
        "node_families": [{"name": "nvingest.fact", "domain_attributes": {
            "kind": "object", "fields": {"source": {"kind": "string", "nonblank": True}}, "required": ["source"]}}],
        "node_types": [{
            "name": "nvingest.fact", "schema_version": 1, "family": "nvingest.fact", "root": True,
            "validate": False, "natural_key": ["key"], "observation": True,
            "payload": {"kind": "object", "fields": {"key": {"kind": "string", "nonblank": True},
                                                     "value": {"kind": "json"}}, "required": ["key"]},
        }],
        "operations": [{
            "name": "nvingest.tail", "kind": "ingest", "writes": ["nvingest.fact"],
            "source": {"entry": "nvingest_source"},
            "input": {"kind": "object", "required": ["path"], "fields": {
                "path": {"kind": "string", "nonblank": True, "description": "the JSON Lines file to tail"},
                "page_size": {"kind": "integer", "minimum": 1.0, "description": "lines per page"},
                "pause_ms": {"kind": "integer", "minimum": 0.0, "maximum": 400.0,
                             "description": "a pause before each page"}}},
            "output": {"kind": "object", "fields": {}},
        }],
    }

    def __init__(self, run):
        self.run, self.wire = run, run.wire
        self.count = 0
        self.latencies = {"wake_to_commit": [], "commit_to_subscriber": [], "source_wake_to_commit": []}
        self.opened = []
        self.stream, self.stream_runs = None, None

    # documents and files

    def doc(self, stem, rebuildable=False):
        self.count += 1
        document_id = f"ingest-{stem}-{os.getpid()}-{self.count}"
        self.open(document_id, rebuildable)
        self.opened.append(document_id)
        return document_id

    def open(self, document_id, rebuildable=False):
        args = {V.G: document_id, "durability": {"mode": "explicit_save"}}
        if rebuildable:
            args.update(rebuildable=True, durability={"mode": "none"})
        return self.wire.ok(V.op("document.open"), args)["result"]

    def file(self, stem, *lines):
        path = self.run.path(f"ingest-{stem}-{os.getpid()}-{self.count}.jsonl")
        with open(path, "w") as handle:
            handle.writelines(json.dumps(line) + "\n" for line in lines)
        return path

    @staticmethod
    def append(path, *lines):
        with open(path, "a") as handle:
            handle.writelines(json.dumps(line) + "\n" for line in lines)

    def close_all(self):
        for document_id in self.opened:
            self.wire.call(V.op("document.close"), {V.G: document_id})
        self.opened = []

    # bindings

    def attach(self, document_id, binding, path, interval_ms=None, source=None, **config):
        args = {V.G: document_id, "binding": binding, "operation": "nvingest.tail",
                "config": dict(config, path=path)}
        if interval_ms is not None:
            args["interval_ms"] = interval_ms
        if source is not None:
            args["source"] = source
        return self.wire.ok("ingest.attach", args)

    def wake(self, document_id, binding):
        return self.wire.ok("ingest.wake", {V.G: document_id, "binding": binding})["result"]

    def status(self, document_id, binding):
        bindings = self.wire.ok("ingest.status", {V.G: document_id})["result"]["bindings"]
        return next((b for b in bindings if b["binding"] == binding), None)

    def quiet(self, document_id, binding, timeout=5):
        """Wait until the binding is idle with every started run settled."""
        def idle():
            status = self.status(document_id, binding)
            runs = status["runs"]
            return status if status["state"] == "idle" and runs["started"] == runs["settled"] else None
        return wait_for(idle, timeout, f"binding {binding} settles",
                        lambda: self.status(document_id, binding))

    def nodes(self, document_id):
        return self.wire.ok(V.op("document.inspect"), {V.G: document_id})["result"]["nodes"]

    def facts(self, document_id, binding=None):
        return {node["payload"]["key"]: node for node in self.nodes(document_id)
                if node["type"] == "nvingest.fact"
                and (binding is None or node["domain_attributes"].get("source") == binding)}

    def lands(self, document_id, keys, claim, timeout=5):
        return wait_for(lambda: set(keys) <= set(self.facts(document_id)), timeout, claim,
                        lambda: sorted(self.facts(document_id)))

    def committed_run(self, document_id, binding, started_ms, latency):
        """The binding's last settled run committed; record start → settle."""
        run = self.quiet(document_id, binding)["last_run"]
        check(run["result"] == "committed" and run.get("receipt_id"), "the run committed with a receipt", run)
        self.latencies[latency].append(round(run["settled_at_ms"] - started_ms, 3))
        return run

    def source_running(self, document_id, binding, other_than=None, timeout=5):
        def running():
            source = self.status(document_id, binding)["source"]
            return source if source["state"] == "running" and source.get("pid") not in (None, other_than) else None
        return wait_for(running, timeout, f"binding {binding}'s source is running",
                        lambda: self.status(document_id, binding)["source"])


def split_bootstrap(ing, source=False):
    doc = ing.doc("split")
    path = ing.file("split", *[up(f"k{i}", i) for i in range(5)])
    ing.attach(doc, "split", path, page_size=1, pause_ms=150, source=True if source else None)
    time.sleep(0.25)  # mid-listing: 5 pages of 150 ms each
    mid = ing.status(doc, "split")
    ing.append(path, up("late", "appended during the listing"))
    status = ing.quiet(doc, "split")
    check(status["runs"]["settled"] >= 5, "a page_size 1 listing of five facts is split into five runs", status)
    check({f"k{i}" for i in range(5)} <= set(ing.facts(doc)), "the split listing lands every fact", sorted(ing.facts(doc)))
    if not source:
        ing.wake(doc, "split")
    ing.lands(doc, ["late"], "the fact appended during the listing lands")
    status = ing.quiet(doc, "split")
    check(status["cursor"] == os.path.getsize(path), "the cursor ends at the end of the file",
          {"cursor": status["cursor"], "size": os.path.getsize(path)})
    check(ing.facts(doc)["late"]["payload"]["value"] == "appended during the listing" and len(ing.facts(doc)) == 6,
          "no fact is lost or doubled", sorted(ing.facts(doc)))
    return {"runs_mid_listing": mid["runs"], "runs": status["runs"]}


def reset_vs_resume(ing):
    doc = ing.doc("reset")
    path, other = ing.file("reset-a", up("a", 1), up("b", 2)), ing.file("reset-o", up("o", 0))
    ing.attach(doc, "keep", other)
    ing.attach(doc, "b", path)
    ing.quiet(doc, "b"), ing.quiet(doc, "keep")
    before, kept = ing.facts(doc, "b"), ing.facts(doc, "keep")
    check(sorted(before) == ["a", "b"] and "o" in kept, "both bindings bootstrap", sorted(ing.facts(doc)))
    same = ing.attach(doc, "b", path)
    check(same["result"]["resumed"] is True and same["result"]["reset"] is False and "receipt" not in same,
          "re-attaching with the same config resumes without a reset", same)
    ing.quiet(doc, "b")
    check({k: n["id"] for k, n in ing.facts(doc, "b").items()} == {k: n["id"] for k, n in before.items()},
          "a resumed binding keeps its nodes", sorted(ing.facts(doc, "b")))
    changed = ing.attach(doc, "b", path, page_size=10)
    check(changed["result"]["reset"] is True and changed["result"]["resumed"] is False and "receipt" in changed,
          "re-attaching with a changed config resets and answers the reset receipt", changed)
    deleted = set(changed["receipt"]["deleted"])
    check({n["id"] for n in before.values()} | {"ingest-cursor:b"} <= deleted,
          "the reset receipt deletes the old cursor and every node the binding wrote", changed["receipt"])
    ing.quiet(doc, "b")
    after = ing.facts(doc, "b")
    check(sorted(after) == ["a", "b"] and not {n["id"] for n in after.values()} & {n["id"] for n in before.values()},
          "the reset binding bootstraps fresh nodes", {k: n["id"] for k, n in after.items()})
    check({k: n["id"] for k, n in ing.facts(doc, "keep").items()} == {k: n["id"] for k, n in kept.items()},
          "another binding's nodes survive the reset", sorted(ing.facts(doc, "keep")))


def pipelined_after_subscribe(ing):
    path = ing.run.socket_path
    raw = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    raw.settimeout(10)
    raw.connect(path)
    reader = raw.makefile("r", encoding="utf-8")
    lines = [{"id": "p-0", "op": "events.subscribe", "args": {}}] + [
        {"id": f"p-{i}", "op": op, "args": {}} for i, op in enumerate(
            ["registry.discover", "ingest.status", "events.subscribe"], start=1)]
    raw.sendall("".join(json.dumps({**ATTRIBUTION, **line}) + "\n" for line in lines).encode())
    answers = []
    while len(answers) < 4:
        answer = Wire.observe(json.loads(reader.readline()))
        if "event" not in answer:
            answers.append(answer)
    raw.close()
    check(answers[0].get("id") == "p-0" and answers[0].get("ok") is True
          and isinstance(answers[0]["result"].get("cursor"), int), "the subscribe answers ok with a cursor", answers[0])
    check([a.get("id") for a in answers[1:]] == ["p-1", "p-2", "p-3"]
          and all(a.get("ok") is False and a["error"]["code"] == "connection_subscribed" for a in answers[1:]),
          "every pipelined line after the subscribe gets an in-order connection_subscribed refusal", answers[1:])
    late = Wire(path)
    try:
        late.ok("registry.discover")
        late.refused("events.subscribe", {}, "invalid_argument", "a subscribe that is not the first request")
        late.ok("registry.discover")
    finally:
        late.sock.close()
    for args, claim in [({"kinds": ["no.such.kind"]}, "an unknown event kind"),
                        ({"filter": {}}, "an unknown filter key")]:
        bad = Wire(path)
        try:
            bad.refused("events.subscribe", args, "invalid_argument", claim)
        finally:
            bad.sock.close()


def wake_commit_latency(ing, samples=5):
    """Append + ingest.wake, recording wake → commit and commit → subscriber.
    Leaves the stream for stream_order."""
    doc = ing.doc("latency")
    path = ing.file("latency", up("seed"))
    stream = Stream(ing.run.socket_path, {V.GS: [doc], "kinds": ["receipt", "ingest.settled"]})
    ing.stream = stream
    ing.attach(doc, "lat", path)
    ing.quiet(doc, "lat")
    runs = []
    for i in range(samples):
        ing.append(path, up(f"w{i}", i))
        started = now_ms()
        ing.wake(doc, "lat")
        ing.lands(doc, [f"w{i}"], f"the woken fact w{i} commits")
        run = ing.committed_run(doc, "lat", started, "wake_to_commit")
        settled = wait_for(lambda: [(at, e) for at, e in stream.of("ingest.settled")
                                    if e.get("detail", {}).get("receipt_id") == run["receipt_id"]],
                           5, "the subscriber sees the run's ingest.settled", lambda: stream.events[-5:])
        ing.latencies["commit_to_subscriber"].append(round(settled[0][0] - run["settled_at_ms"], 3))
        runs.append(run["receipt_id"])
    ing.stream_runs = runs
    return {"receipts": runs}


def stream_order(ing):
    stream, runs = getattr(ing, "stream", None), getattr(ing, "stream_runs", None)
    check(stream and runs, "wake_commit_latency left committed runs to order", None)
    events = [e for _, line in stream.events for e in [line.get("event")] if e]
    cursors = [e["cursor"] for e in events]
    check(cursors == sorted(cursors) and len(set(cursors)) == len(cursors), "stream cursors strictly increase", cursors)
    for receipt_id in runs:
        receipt = [i for i, e in enumerate(events) if e["kind"] == "receipt" and receipt_id in json.dumps(e)]
        settled = [i for i, e in enumerate(events) if e["kind"] == "ingest.settled"
                   and e.get("detail", {}).get("receipt_id") == receipt_id]
        check(len(receipt) == 1 and len(settled) == 1 and receipt[0] < settled[0],
              f"the stream carries run {receipt_id}'s receipt, then its ingest.settled",
              {"receipt": receipt, "settled": settled, "kinds": [e["kind"] for e in events]})
    stream.close()


def burst(ing):
    # This private fixture's worker accepts pause_ms; widen only its test
    # declaration, still below the host's 3 s call timeout. Keep a run in
    # flight while fifty owner/connection handoffs contend on a loaded host.
    declarations = copy.deepcopy(Ingest.NVINGEST)
    declarations["operations"][0]["input"]["fields"]["pause_ms"]["maximum"] = 2000.0
    ing.wire.ok("registry.reload", declarations)
    try:
        doc = ing.doc("burst")
        path = ing.file("burst", up("seed"))
        ing.attach(doc, "burst", path, pause_ms=2000)
        before = ing.quiet(doc, "burst")["runs"]["started"]
        ing.append(path, up("burst"))
        # Send a burst, without waiting for fifty scheduling round trips. On
        # a loaded host those round trips can outlast several runs,
        # which tests a sustained stream rather than wake coalescing.
        wire = Wire(ing.run.socket_path)
        requests = [{"id": f"burst-{i}", "op": "ingest.wake",
                     "args": {V.G: doc, "binding": "burst"}} for i in range(50)]
        try:
            wire.file.writelines(json.dumps(request) + "\n" for request in requests)
            wire.file.flush()
            for request in requests:
                response = Wire.observe(json.loads(wire.file.readline()))
                check(response.get("id") == request["id"] and response.get("ok") is True,
                      "every pipelined burst wake succeeds in order", response)
        finally:
            wire.file.close()
            wire.sock.close()
        after = ing.quiet(doc, "burst")["runs"]["started"]
        check(1 <= after - before <= 2, "a burst of 50 wakes during a run coalesces to one or two runs",
              {"before": before, "after": after})
        ing.lands(doc, ["burst"], "the burst's fact lands", timeout=1)
        return {"runs": after - before}
    finally:
        ing.wire.ok("registry.reload", Ingest.NVINGEST)


def scheduler_tick(ing):
    doc = ing.doc("tick")
    path = ing.file("tick", up("seed"))
    ing.attach(doc, "tick", path, interval_ms=1000)
    ing.quiet(doc, "tick")
    ing.append(path, up("unwoken"))
    started = time.time()
    ing.lands(doc, ["unwoken"], "with every wake dropped, the scheduler tick commits the append", timeout=4)
    return {"seconds": round(time.time() - started, 3)}


def wake_over_wire(ing):
    doc = ing.doc("wake")
    path = ing.file("wake", up("seed"))
    ing.attach(doc, "w", path)
    ing.quiet(doc, "w")
    ing.append(path, up("woken"))
    wire, args = ing.wire, {V.G: doc, "binding": "w"}
    wire.refused("ingest.wake", dict(args, target={"fence": {"kind": V.WHOLE, V.G: doc,
                                                             "session": "s-0-0-0", "revision": 0}}),
                 "invalid_target", "a fenced ingest.wake")
    wire.refused("ingest.wake", dict(args, extra=1), "invalid_input", "an ingest.wake with an unknown argument")
    wire.refused("ingest.wake", dict(args, binding="no-such-binding"), "binding_unknown", "a wake of an unknown binding")
    check(not {"woken"} & set(ing.facts(doc)), "a refused wake runs nothing", sorted(ing.facts(doc)))
    result = ing.wake(doc, "w")
    check(result.get(V.G) == doc and result.get("binding") == "w" and result.get("state"),
          "ingest.wake answers the binding and its state", result)
    ing.lands(doc, ["woken"], "an unfenced wake commits the append", timeout=2)


def reload_catchup(ing):
    doc = ing.doc("reload")
    path = ing.file("reload", up("seed"))
    ing.attach(doc, "r", path)
    before = ing.quiet(doc, "r")
    ing.append(path, up("reloaded"))
    generation = ing.wire.ok("registry.reload", Ingest.NVINGEST)["result"]["generation"]
    ing.lands(doc, ["reloaded"], "a provider reload catches the binding up without a wake", timeout=3)
    after = ing.quiet(doc, "r")
    check(generation > before["generation"] and after["generation"] == generation,
          "the binding runs on the reloaded generation", {"before": before["generation"], "reload": generation,
                                                          "after": after["generation"]})


def none_rebuild(ing):
    doc = ing.doc("none", rebuildable=True)
    path = ing.file("none", up("a", 1), up("b", {"x": [1, 2]}), up("c"), rm("c"), up("a", 3))
    ing.attach(doc, "n", path)
    ing.quiet(doc, "n")
    first = sorted(ing.nodes(doc), key=lambda node: node["id"])
    check(sorted(n["payload"].get("key") for n in first if n["type"] == "nvingest.fact") == ["a", "b"],
          "the none document holds the folded facts", first)
    ing.wire.ok(V.op("document.close"), {V.G: doc})
    ing.open(doc, rebuildable=True)
    check(ing.nodes(doc) == [], "a none document reopens empty", ing.nodes(doc))
    ing.attach(doc, "n", path)
    ing.quiet(doc, "n")
    second = sorted(ing.nodes(doc), key=lambda node: node["id"])
    check(second == first, "the reopened none document rebuilds to the same nodes", {"first": first, "second": second})
    ing.wire.refused(V.op("document.save"), {V.G: doc, "path": ing.run.path("none.json")}, "save_mode",
                     "saving a none document")


def remove_line(ing):
    doc = ing.doc("remove")
    path = ing.file("remove", up("a"), up("b"))
    ing.attach(doc, "rm", path)
    ing.quiet(doc, "rm")
    ing.append(path, rm("a"), rm("never-there"))
    ing.wake(doc, "rm")
    wait_for(lambda: "a" not in ing.facts(doc), 5, "a remove line removes the node", lambda: sorted(ing.facts(doc)))
    run = ing.quiet(doc, "rm")["last_run"]
    check(run["result"] == "committed" and sorted(ing.facts(doc)) == ["b"],
          "removing an absent key is a no-op in a committed run", {"run": run, "facts": sorted(ing.facts(doc))})


def undeclared_type(ing):
    doc = ing.doc("undeclared")
    path = ing.file("undeclared", up("a"))
    ing.attach(doc, "u", path)
    cursor = ing.quiet(doc, "u")["cursor"]
    ing.append(path, up("t", type="nvext.stamp"))
    ing.wake(doc, "u")
    status = wait_for(lambda: (lambda s: s if s["last_run"]["result"] == "error" else None)(ing.status(doc, "u")),
                      5, "the run with an off-declaration edit errors", lambda: ing.status(doc, "u"))
    check("ingest_edit_refused" in json.dumps(status["last_error"]) and status["cursor"] == cursor
          and "t" not in ing.facts(doc) and status["backoff_ms"] > 0,
          "an ingest edit on a type the operation does not write is refused, keeps the cursor and backs off", status)
    ing.wire.ok("ingest.detach", {V.G: doc, "binding": "u"})
    fenced = ing.run.p.fenced({"id": doc, **_head(ing, doc)}, {"edits": [
        {"kind": "upsert", "type": "no.such.type", "key": {"key": "z"}, "payload": {"key": "z"}}]})
    before = ing.nodes(doc)
    ing.wire.refused("nonvisual.apply_batch", fenced, "unknown_declaration", "a wire upsert of an undeclared type")
    check(ing.nodes(doc) == before, "the refused upsert changes nothing", None)
    return {"last_error": status["last_error"]}


def _head(ing, doc):
    result = ing.wire.ok(V.op("document.inspect"), {V.G: doc})["result"]
    return {"session": result["session"], "revision": result["revision"]}


def key_conflict(ing):
    doc = ing.doc("conflict")
    path = ing.file("conflict", up("a"))
    ing.attach(doc, "k", path)
    ing.quiet(doc, "k")
    for edits, claim in [
        ([{"kind": "nonvisual.create", "id": "dup", "type": "nvingest.fact", "payload": {"key": "a"}}],
         "a create whose key an ingested fact holds"),
        ([{"kind": "nonvisual.create", "id": f"dup-{i}", "type": "nvingest.fact", "payload": {"key": "twice"}}
          for i in range(2)], "two creates of one key in a batch"),
    ]:
        before = ing.nodes(doc)
        fenced = ing.run.p.fenced({"id": doc, **_head(ing, doc)}, {"edits": edits})
        ing.wire.refused("nonvisual.apply_batch", fenced, "natural_key_conflict", claim)
        check(ing.nodes(doc) == before, f"{claim}: nothing changed", None)


def status_coherent(ing):
    """ingest.status mid-run: last_run is the last settled run only."""
    doc = ing.doc("coherent")
    path = ing.file("coherent", up("a"))
    ing.attach(doc, "c", path, pause_ms=300)
    ing.quiet(doc, "c")
    ing.wake(doc, "c")
    samples = []
    deadline = time.time() + 0.4
    while time.time() < deadline:
        samples.append(ing.status(doc, "c"))
        time.sleep(0.03)
    for status in samples:
        run = status.get("last_run") or {}
        check(run.get("started_at_ms", 0) <= run.get("settled_at_ms", float("inf")),
              "last_run's start precedes its settle (it describes one settled run)", status)
        if status["state"] != "idle":
            check(isinstance(status.get("current_run"), dict) and "started_at_ms" in status["current_run"],
                  "a running binding reports its in-flight run as current_run", status)
    ing.quiet(doc, "c")


def lag_recovery(ing, commits=3000):
    wire = ing.wire
    doc = ing.doc("lag")
    stalled = Stream(ing.run.socket_path, read=False)
    head = _head(ing, doc)
    writer = Wire(ing.run.socket_path)
    refused = []

    def replies():
        for _ in range(commits):
            answer = Wire.observe(json.loads(writer.file.readline()))
            if not answer.get("ok"):
                refused.append(answer)
    reader = threading.Thread(target=replies)
    reader.start()
    for i in range(commits):
        args = ing.run.p.fenced({"id": doc, "session": head["session"], "revision": head["revision"] + i},
                                   {"edits": [{"kind": "nonvisual.put", "id": "n", "family": "metric", "value": i}]})
        writer.file.write(json.dumps({**ATTRIBUTION, "id": f"l-{i}", "op": "nonvisual.apply_batch", "args": args}) + "\n")
    writer.file.flush()
    reader.join()
    writer.sock.close()
    check(not refused, "every pipelined commit lands", refused[:2])
    stalled.start()
    # No later change: the host is quiet once the pipelined commits land.
    wait_for(lambda: stalled.closed, 5, "a stalled subscriber on a quiet host gets lag and a close",
             lambda: {"events": len(stalled.events), "last": stalled.events[-1:]})
    kinds = [line.get("event", {}).get("kind") for _, line in stalled.events]
    check(kinds and kinds[-1] == "lag" and kinds.count("lag") == 1, "the overflowed stream ends with one lag", kinds[-3:])
    # Recover: subscribe again, resync, drop events at or before the resync cursor.
    fresh = Stream(ing.run.socket_path, {V.GS: [doc], "kinds": ["receipt"]})
    synced = wire.ok("resync")["result"]
    entry = synced[V.GS][doc]
    head = _head(ing, doc)
    check(entry["revision"] == head["revision"] and entry["session"] == head["session"],
          "resync's document matches its readback", {"resync": {k: entry[k] for k in ("session", "revision")},
                                                    "inspect": head})
    ing.run.commit({"id": doc, **head}, "after-resync")
    kept = wait_for(lambda: [e for _, line in fresh.events for e in [line.get("event")]
                             if e and e["cursor"] > synced["cursor"]], 5, "the resubscribed stream delivers new commits")
    receipt = kept[0].get("receipt") or kept[0].get("detail") or kept[0]
    check(json.dumps(receipt).count(f'"revision_before": {entry["revision"]}') >= 1,
          "the first event after the resync cursor starts at the resynced revision (no gap)",
          {"resync": entry["revision"], "event": kept[0]})
    fresh.close()


def source_append_no_wake(ing, samples=3):
    doc = ing.doc("source")
    path = ing.file("source", up("seed"))
    ing.attach(doc, "s", path, source=True)
    ing.source_running(doc, "s")
    ing.quiet(doc, "s")
    for i in range(samples):
        ing.append(path, up(f"s{i}", i))
        started = now_ms()
        ing.lands(doc, [f"s{i}"], "a source wake commits an append with no manual wake", timeout=5)
        ing.committed_run(doc, "s", started, "source_wake_to_commit")


def source_kill_no_loss(ing):
    doc = ing.doc("kill")
    path = ing.file("kill", up("seed"))
    stream = Stream(ing.run.socket_path, {V.GS: [doc], "kinds": ["ingest.source"]})
    ing.attach(doc, "k", path, source=True)
    first = ing.source_running(doc, "k")
    ing.quiet(doc, "k")
    os.kill(first["pid"], 9)
    ing.append(path, up("during-restart"))
    second = ing.source_running(doc, "k", other_than=first["pid"], timeout=8)
    check(second["restarts"] == first["restarts"] + 1, "a killed source is restarted once", [first, second])
    ing.lands(doc, ["during-restart"], "the fact appended while the source was down lands")
    ing.append(path, up("after-restart"))
    ing.lands(doc, ["after-restart"], "the restarted source wakes on the next append")
    wait_for(lambda: stream.of("ingest.source"), 3, "the restart reaches subscribers as ingest.source")
    stream.close()


def reload_restarts_source(ing):
    doc = ing.doc("reloadsrc")
    path = ing.file("reloadsrc", up("seed"))
    ing.attach(doc, "rs", path, source=True)
    first = ing.source_running(doc, "rs")
    ing.quiet(doc, "rs")
    ing.append(path, up("reloaded"))
    ing.wire.ok("registry.reload", Ingest.NVINGEST)
    ing.source_running(doc, "rs", other_than=first["pid"])
    ing.lands(doc, ["reloaded"], "a reload with a live source catches up")
    try:
        os.kill(first["pid"], 0)
        reaped = False
    except ProcessLookupError:
        reaped = True
    check(reaped, "the reload reaps the old source process", first)


# name -> (function, status when not run). Pending checks need the source
# watcher (ingest v1 §5, T-08922) and are enabled when it lands.
INGEST_CHECKS = [
    ("split_bootstrap", split_bootstrap, None),
    ("split_bootstrap_source", lambda ing: split_bootstrap(ing, source=True), None),
    ("reset_vs_resume", reset_vs_resume, None),
    ("pipelined_after_subscribe", pipelined_after_subscribe, None),
    ("wake_commit_latency", wake_commit_latency, None),
    ("stream_order", stream_order, None),
    ("burst", burst, None),
    ("scheduler_tick", scheduler_tick, None),
    ("wake_over_wire", wake_over_wire, None),
    ("reload_catchup", reload_catchup, None),
    ("none_rebuild", none_rebuild, None),
    ("remove_line", remove_line, None),
    ("undeclared_type", undeclared_type, None),
    ("key_conflict", key_conflict, None),
    ("status_coherent", status_coherent, None),
    ("lag_recovery", lag_recovery, None),
    ("source_append_no_wake", source_append_no_wake, None),
    ("source_kill_no_loss", source_kill_no_loss, None),
    ("reload_restarts_source", reload_restarts_source, None),
]

UNREACHABLE = {
    "rebased_commit": "A node-scoped commit whose document moved between stage and commit carries rebased:true, but "
                      "the write lane serializes an ingest run's stage and commit, so no wire client can move the "
                      "document in between (T-08919). Core unit tests cover the rebase.",
}


def ingest(run):
    ing = Ingest(run)
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    checks, failed = {}, []
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    try:
        for name, function, skipped in INGEST_CHECKS:
            if skipped:
                checks[name] = {"status": skipped}
                print(f"      ingest.{name}: {skipped}")
                continue
            began = time.time()
            try:
                evidence = function(ing)
                checks[name] = {"status": "pass", "seconds": round(time.time() - began, 3)}
                if evidence:
                    checks[name]["evidence"] = evidence
            except Red as failure:
                checks[name] = {"status": "fail", "seconds": round(time.time() - began, 3), "reason": str(failure)}
                failed.append(name)
            except Exception:
                checks[name] = {"status": "fail", "reason": traceback.format_exc(limit=3).strip()}
                failed.append(name)
            ing.close_all()  # detach its bindings, so later checks see a quiet host
            print(f"      ingest.{name}: {checks[name]['status']}"
                  + (f" ({checks[name]['reason'][:300]})" if checks[name]["status"] == "fail" else ""))
        for name, reason in UNREACHABLE.items():
            checks[name] = {"status": "unreachable_over_wire", "reason": reason}
    finally:
        ing.close_all()
        with _evidence(run.artifact_dir, stamp) as handle:
            artifact = handle.name
            json.dump({
                "suite": "cardo wire conformance, class ingest (ingest v1 §12)",
                "target": run.p.name,
                "socket": run.socket_path,
                "started_at": started,
                "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "checks": checks,
                "latencies_ms": ing.latencies,
                "latency_definitions": {
                    "wake_to_commit": "client clock just before ingest.wake → the host's last_run.settled_at_ms "
                                      "of the run that committed the one-fact append",
                    "commit_to_subscriber": "last_run.settled_at_ms → arrival of that run's ingest.settled "
                                            "event at an events.subscribe client",
                    "source_wake_to_commit": "client clock just after the append (no manual wake) → "
                                             "last_run.settled_at_ms of the committing run",
                },
                "thresholds": None,
            }, handle, indent=2)
            handle.write("\n")
        print(f"      ingest artifact: {artifact}")
    check(not failed, "every ingest check holds", failed)


# --- ingest_ledger, projections v1 §8 (the ingest class, extended) ---------------------

SEATS_OP = "proofseat.project"
SEATS_DOC = "seats"


def _seats(binary, path, *args):
    """The product writing the seat model from another process: one state
    change and the ledger rows naming it, in one transaction."""
    done = subprocess.run([binary, "seats", "--ledger", path, *map(str, args)],
                          capture_output=True, text=True, check=True)
    return json.loads(done.stdout)


def _seat_model(path):
    """The seat model as it is now, keyed as the projection keys it."""
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        seats = {("seat", s): {"seat": s, "status": st}
                 for s, st in conn.execute("SELECT seat, status FROM proof_seats")}
        runtimes = {("runtime", r): {"runtime": r, "seat": s, "state": st}
                    for r, s, st in conn.execute("SELECT runtime, seat, state FROM proof_runtimes")}
    finally:
        conn.close()
    return {**seats, **runtimes}


def _projected(wire):
    """The projection's observation nodes: (kind, key) -> (node id, payload)."""
    nodes = wire.ok(V.op("document.inspect"), {V.G: SEATS_DOC})["result"]["nodes"]
    return {(n["type"].split(".")[1], n["payload"][n["type"].split(".")[1]]): (n["id"], n["payload"])
            for n in nodes if n["type"] in ("proofseat.seat", "proofseat.runtime")}


def _seat_binding(wire):
    bindings = wire.ok("ingest.status", {V.G: SEATS_DOC})["result"]["bindings"]
    return bindings[0] if bindings else None


def _seats_caught_up(wire, ledger, claim, timeout=30):
    """Idle with every run settled, the cursor a ledger cursor, and the
    projection equal to the seat model."""
    def done():
        status = _seat_binding(wire)
        cursor = status["cursor"] or {}
        if status["state"] != "idle" or status["runs"]["started"] != status["runs"]["settled"]:
            return None
        if set(cursor) != {"incarnation", "seq"}:
            return None
        model = _seat_model(ledger)
        projected = {key: payload for key, (_, payload) in _projected(wire).items()}
        return status if projected == model else None
    return wait_for(done, timeout, claim, lambda: {"status": _seat_binding(wire),
                                                  "model": len(_seat_model(ledger)),
                                                  "projected": len(_projected(wire))})


def ingest_ledger(run):
    """projections v1 §8, the ingest class extended to a Rust binding: an
    in-process LedgerIngest binding (B1, S5) projects cardo-proof's seat model,
    an S2 ledger plus state tables, end to end. Killed mid-catch-up and
    restarted, it resumes from the cursor its commits wrote into the document,
    not a reset, and every row's key is present after catch-up."""
    binary = os.path.join(REPO, "target", "debug", run.p.host_binary)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it before the ingest_ledger class")
    # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    work = tempfile.mkdtemp(prefix="cardo-seats.", dir="/tmp")
    host_socket = os.path.join(work, "host.sock")
    ledger = os.path.join(work, "seats.sqlite")
    saved = os.path.join(work, "seats.json")
    argv = run.p.serve_argv(binary, host_socket, os.path.join(work, "state")) + ["--ledger", ledger]
    log = os.path.join(work, "host.log")
    # Every projector read holds 25 ms, so a catch-up of 600 rows in reads of
    # 20 takes 30 runs and the suite can kill the host in the middle of it.
    env = dict(os.environ, CARDO_PROOF_SEAT_PAUSE_MS="25")
    attach = {V.G: SEATS_DOC, "binding": "seats", "operation": SEATS_OP, "config": {},
              "interval_ms": 60000}
    durability = {"mode": "per_commit", "path": saved}
    evidence = {}
    host = wire = None
    try:
        with run.front(host_socket) as path:
            host = run.p.serve_host(argv, log, env)
            wire = Wire(path)
            operations = {op["name"]: op for op in wire.ok("registry.discover")["result"]["operations"]}
            check(operations.get(SEATS_OP, {}).get("kind") == "ingest",
                  "discovery declares the seat projection as an ingest operation", operations.get(SEATS_OP))
            # 1. The bootstrap pages a seeded model at call time, then the
            #    cursor is the ledger's {incarnation, seq}.
            _seats(binary, ledger, "bulk", "a", 120)
            _seats(binary, ledger, "runtime", "a-00001", "r-1", "live")
            wire.ok(V.op("document.open"), {V.G: SEATS_DOC, "durability": durability})
            wire.ok("ingest.attach", attach)
            status = _seats_caught_up(wire, ledger, "the bootstrap projects every seat and runtime")
            check(status["runs"]["settled"] >= 3, "120 seats bootstrap in pages of 50: three runs at least",
                  status["runs"])
            incarnation = status["cursor"]["incarnation"]
            # 2. Rows name keys and the projector re-reads them: an update, a
            #    new runtime, and a removed seat with its runtime.
            _seats(binary, ledger, "put", "a-00002", "idle")
            _seats(binary, ledger, "runtime", "a-00003", "r-3", "live")
            _seats(binary, ledger, "remove", "a-00001")
            wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
            _seats_caught_up(wire, ledger, "rows project: an update, a new runtime and a removal")
            projected = _projected(wire)
            check(("seat", "a-00001") not in projected and ("runtime", "r-1") not in projected
                  and projected[("seat", "a-00002")][1]["status"] == "idle" and ("runtime", "r-3") in projected,
                  "the projection re-read every key the rows named", sorted(projected)[:5])
            # 3. Killed mid-catch-up.
            before = _seat_binding(wire)["cursor"]["seq"]
            head = _seats(binary, ledger, "bulk", "b", 600)["head"]
            wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
            mid = wait_for(lambda: (lambda c: c if c.get("bootstrap") is None and before < c.get("seq", 0) < head
                                    else None)(_seat_binding(wire)["cursor"] or {}),
                           30, "the binding is mid-catch-up", lambda: _seat_binding(wire))
            ids = {key: node_id for key, (node_id, _) in _projected(wire).items()}
            wire.sock.close()
            host.kill()
            evidence["killed_at"] = {"cursor_seq": mid["seq"], "head": head, "projected": len(ids)}
            # Written while the host is down.
            head = _seats(binary, ledger, "bulk", "c", 40)["head"]
            # 4. Restarted: the document reopens from its per-commit file and
            #    the binding resumes from the cursor in it.
            host = run.p.serve_host(argv, log, env)
            wire = Wire(path)
            wire.ok(V.op("document.open"), {V.G: SEATS_DOC, "source": saved, "durability": durability})
            resumed = wire.ok("ingest.attach", attach)["result"]
            evidence["reattach"] = resumed
            check(resumed.get("resumed") is True and resumed.get("reset") is False,
                  "after the restart the binding resumed, not reset, from the cursor its commits wrote", resumed)
            status = _seats_caught_up(wire, ledger, "the resumed binding catches up to the head")
            check(status["cursor"] == {"incarnation": incarnation, "seq": head},
                  "the resumed cursor ends at the ledger's head, in the same incarnation",
                  {"cursor": status["cursor"], "head": head})
            check(status["last_reset_reason"] is None, "no reset happened", status["last_reset_reason"])
            after = {key: node_id for key, (node_id, _) in _projected(wire).items()}
            moved = {key: (node_id, after.get(key)) for key, node_id in ids.items() if after.get(key) != node_id}
            check(not moved, "every node projected before the kill keeps its id: resumed, not rebuilt",
                  dict(list(moved.items())[:5]))
            model = _seat_model(ledger)
            check(all(("seat", f"b-{n:05}") in model for n in range(600))
                  and all(("seat", f"c-{n:05}") in model for n in range(40)),
                  "the model holds every appended seat", len(model))
            evidence["caught_up"] = {"cursor": status["cursor"], "projected": len(after), "model": len(model)}
            wire.sock.close()
            wire = None
    finally:
        if wire is not None:
            wire.sock.close()
        if host is not None:
            host.stop()
        shutil.rmtree(work, ignore_errors=True)
        if evidence and run.artifact_dir and not run.break_mode:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            with _evidence(run.artifact_dir, f"ingest-ledger-{stamp}") as handle:
                json.dump({"suite": "cardo wire conformance, class ingest_ledger (projections v1 §8)",
                           "target": run.p.name, "evidence": evidence}, handle, indent=2)
                handle.write("\n")


# It serves its own host with a ledger, as durable does, and its break is
# drop_cursor_write (projections v1 §8).
DURABLE_CLASSES.append("ingest_ledger")
V2_CLASSES.append(ingest_ledger)
RED_CLASSES.append("ingest_ledger")
# A red class whose break_proxy mode isn't its own name.
RED_BREAKS = {"ingest_ledger": "drop_cursor_write"}
# The class assertion a red class must fail on; any other red is not proof.
RED_CLAIMS = {"ingest_ledger": "resumed, not reset", "cause": "answers a receipt whose cause is that object"}


# --- rebuild_live (F2) and bootstrapping (B6), projections v1 §8 ----------------

# Breaks a host carries only in its redproof build (cardo-proof's `redproof`
# feature, projections v1 §8): the class serves target/debug/<host>-redproof
# with CARDO_RUNTIME_BREAK and CARDO_PROOF_BREAK naming the mode, and
# break_proxy forwards unchanged. Every other mode is the proxy's own.
HOST_BREAKS = {"skip_sweep", "snapshot_pages", "more_means_caught_up"}
SEATS_T0 = "2026-01-01T00:00:00.000Z"


def _minutes(minutes):
    """SEATS_T0 plus `minutes`, in RFC 3339."""
    return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(1767225600 + minutes * 60))


class SeatHost:
    """cardo-proof serve --ledger (and --clock) on a seat model the class
    owns, through run.front, restartable on the same ledger and clock."""

    def __init__(self, run, work, path, clock=None):
        self.run, self.work, self.path, self.clock = run, work, path, clock
        self.ledger = os.path.join(work, "seats.sqlite")
        self.socket = os.path.join(work, "host.sock")
        name = run.p.host_binary
        self.env = dict(os.environ)
        if run.break_mode in HOST_BREAKS:
            name += "-redproof"
            self.env.update(CARDO_RUNTIME_BREAK=run.break_mode, CARDO_PROOF_BREAK=run.break_mode)
        self.binary = os.path.join(REPO, "target", "debug", name)
        if not os.path.exists(self.binary):
            raise RuntimeError(f"no {self.binary}: build it before this class")
        self.host = self.wire = None

    def seats(self, *args):
        return _seats(os.path.join(REPO, "target", "debug", self.run.p.host_binary), self.ledger, *args)

    def set_clock(self, minutes):
        # Replaced whole, never rewritten in place: the host reads the file
        # on every poll tick, and a torn read is not a time.
        with open(self.clock + ".next", "w") as handle:
            handle.write(_minutes(minutes) + "\n")
        os.replace(self.clock + ".next", self.clock)

    def start(self, pause_ms=0):
        argv = self.run.p.serve_argv(self.binary, self.socket, os.path.join(self.work, "state"))
        argv += ["--ledger", self.ledger] + (["--clock", self.clock] if self.clock else [])
        env = dict(self.env, CARDO_PROOF_SEAT_PAUSE_MS=str(pause_ms))
        self.host = self.run.p.serve_host(argv, os.path.join(self.work, "host.log"), env)
        self.wire = Wire(self.path)
        # A loaded machine slows the host, never the claims: a call may take
        # minutes before the class gives up on the harness, not on a claim.
        self.wire.sock.settimeout(180)
        return self.wire

    def alive(self):
        """A host that exited is a harness failure, never a claim."""
        if self.host is not None and self.host.process.poll() is not None:
            with open(os.path.join(self.work, "host.log")) as handle:
                tail = handle.read()[-600:]
            raise RuntimeError(f"the seat host exited {self.host.process.returncode}: {tail}")

    def open(self):
        """The projection: rebuildable, ingest_only, never persisted."""
        return self.wire.ok(V.op("document.open"), {V.G: SEATS_DOC, "durability": {"mode": "none"},
                                              "rebuildable": True, "ingest_only": True})["result"]

    def attach(self, binding="seats", resync_every_ms=None):
        args = {V.G: SEATS_DOC, "binding": binding, "operation": SEATS_OP, "config": {},
                "interval_ms": 60000}
        if resync_every_ms:
            args["resync_every_ms"] = resync_every_ms
        return self.wire.ok("ingest.attach", args)["result"]

    def status(self, binding="seats"):
        bindings = self.wire.ok("ingest.status", {V.G: SEATS_DOC})["result"]["bindings"]
        return next((b for b in bindings if b["binding"] == binding), None)

    def head(self):
        conn = sqlite3.connect(f"file:{self.ledger}?mode=ro", uri=True)
        try:
            return conn.execute("SELECT seq FROM sqlite_sequence WHERE name = 'cardo_ledger_rows'").fetchone()[0]
        finally:
            conn.close()

    def quiet(self, claim, after_ms=0, timeout=30):
        """Idle with every run settled, caught up, the cursor at the
        ledger's head, and a run settled since `after_ms`."""
        def done():
            self.alive()
            status = self.status()
            cursor = status["cursor"] or {}
            last = status["last_run"] or {}
            if (status["state"] != "idle" or status["runs"]["started"] != status["runs"]["settled"]
                    or status["caught_up"] is not True or cursor.get("seq") != self.head()
                    or (last.get("settled_at_ms") or 0) < after_ms):
                return None
            return status
        return wait_for(done, timeout, claim, lambda: {"status": self.status(), "head": self.head()})

    def kill(self):
        if self.wire is not None:
            self.wire.sock.close()
            self.wire = None
        if self.host is not None:
            self.host.kill()
            self.host = None

    def stop(self):
        if self.wire is not None:
            self.wire.sock.close()
            self.wire = None
        if self.host is not None:
            self.host.stop()
            self.host = None


def _observations(wire):
    """The projection's observation nodes by (type, natural key), with
    their payload, domain attributes and lineage parent (F2's snapshot). A
    runtime's `seat_ref` reference and parent are ids minted per build, so they
    compare as the seat's key."""
    nodes = [n for n in wire.ok(V.op("document.inspect"), {V.G: SEATS_DOC})["result"]["nodes"]
             if n["type"] in ("proofseat.seat", "proofseat.runtime")]
    seat_of = {n["id"]: n["payload"]["seat"] for n in nodes if n["type"] == "proofseat.seat"}
    observed = {}
    for n in nodes:
        domain = dict(n["domain_attributes"])
        if "seat_ref" in domain:
            domain["seat_ref"] = seat_of.get(domain["seat_ref"], domain["seat_ref"])
        parent = ((n.get("hierarchies") or {}).get("proofseat.lineage") or {}).get("parent")
        observed[(n["type"], n["payload"][n["type"].split(".")[1]])] = {
            "payload": n["payload"], "domain": domain, "parent": seat_of.get(parent, parent)}
    return observed


def _diff(live, rebuilt):
    return {f"{kind} {key}": {"live": live.get((kind, key)), "rebuilt": rebuilt.get((kind, key))}
            for kind, key in sorted(set(live) | set(rebuilt)) if live.get((kind, key)) != rebuilt.get((kind, key))}


def _rebuilt(seats, live, head, claim, evidence):
    """F2: snapshot the live projection, restart the process (durability
    none, so it opens empty), bootstrap and catch up to the same head, and
    diff by (type, natural key). The binding is detached first, so nothing
    moves the snapshot."""
    seats.wire.ok("ingest.detach", {V.G: SEATS_DOC, "binding": "seats"})
    seats.kill()
    seats.start()
    seats.open()
    seats.attach()
    status = seats.quiet("the restarted host rebuilds the projection to the same head")
    check(status["cursor"]["seq"] == head, "the rebuild caught up to the same head",
          {"cursor": status["cursor"], "head": head})
    rebuilt = _observations(seats.wire)
    diff = _diff(live, rebuilt)
    evidence.update(live=len(live), rebuilt=len(rebuilt), head=head, diff=dict(list(diff.items())[:6]))
    check(not diff, claim, {"differs": len(diff), "first": dict(list(diff.items())[:4])})
    return rebuilt


def _f2_main(run, path, work, evidence):
    """Appends, interior deletes of read rows, compaction, pruning, and
    live_until expiry at a fixed clock, both by time (a sweep commit with no
    event) and by an upsert whose live_until has passed (turned into a
    remove)."""
    seats = SeatHost(run, work, path, clock=os.path.join(work, "clock"))
    try:
        seats.set_clock(0)
        seats.seats("bulk", "a", 120)
        seats.seats("runtime", "a-00001", "r-1", "live")
        for seat, minutes in (("x-1", 30), ("x-2", 30), ("z-1", None)):
            seats.seats("put", seat, "live", *([_minutes(minutes)] if minutes else []))
        seats.seats("runtime", "x-1", "rx-1", "live")
        seats.seats("runtime", "z-1", "rz-1", "live")
        seats.seats("put", "y-1", "live")
        seats.start()
        seats.open()
        seats.attach()
        seats.quiet("the main leg's bootstrap catches up")
        # Steady state, then deletes, compaction and a prune of rows the
        # binding has read: none of them may change the projection.
        seats.seats("put", "a-00002", "idle")
        seats.seats("remove", "a-00003")
        read = seats.seats("runtime", "a-00004", "r-4", "live")["head"]
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
        seats.quiet("the main leg applies its updates")
        seats.seats("delete", read)
        seats.seats("compact", read - 1)
        seats.seats("prune", 40)
        # Expiry: y-1's change sets a live_until already past at the clock
        # it is applied at, z-1's one still ahead; then time passes x-1 and
        # x-2 (and rx-1) with no event at all.
        seats.seats("put", "y-1", "idle", _minutes(40))
        seats.seats("put", "z-1", "idle", _minutes(50))
        seats.set_clock(45)
        mark = now_ms()
        head = seats.seats("put", "a-00005", "idle")["head"]
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
        status = seats.quiet("the main leg settles after the clock passes x-1's live_until", after_ms=mark)
        evidence["main"] = {"live_until_next_ms": status["live_until_next_ms"], "cursor": status["cursor"]}
        live = _observations(seats.wire)
        _rebuilt(seats, live, head, "F2 main leg: the rebuilt projection equals the live one",
                 evidence["main"])
        gone = [key for key in (("proofseat.seat", "x-1"), ("proofseat.seat", "x-2"),
                                ("proofseat.runtime", "rx-1"), ("proofseat.seat", "y-1")) if key in live]
        check(not gone, "expired seats and runtimes left the live projection", gone)
        check(live.get(("proofseat.seat", "z-1"), {}).get("domain", {}).get("live_until") == _minutes(50),
              "a seat whose live_until is still ahead stays, with it", live.get(("proofseat.seat", "z-1")))
    finally:
        seats.stop()


def _f2_deleted_unread(run, path, work, evidence):
    """A key whose only event was deleted before ingest read it, and a
    removed key whose events were deleted unread: the live projection learns
    of both only from a resync pass that started after the deletes."""
    seats = SeatHost(run, work, path)
    try:
        seats.seats("bulk", "a", 60)
        seats.seats("put", "j-1", "live")
        seats.seats("runtime", "j-1", "rj-1", "live")
        seats.start()
        seats.open()
        seats.attach(resync_every_ms=1500)
        seats.quiet("the deleted-unread leg's bootstrap catches up")
        added = seats.seats("put", "k-new", "live")["head"]
        seats.seats("delete", added)
        removed = seats.seats("remove", "j-1")
        for seq in range(removed["head"] - removed["rows"] + 1, removed["head"] + 1):
            seats.seats("delete", seq)
        head = seats.seats("put", "l-1", "live")["head"]
        mark = now_ms()
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})

        def passed():
            status = seats.status()
            last = (status.get("resync") or {}).get("last") or {}
            return status if (last.get("started_at_ms") or 0) > mark else None
        deadline = time.time() + 8
        while not passed() and time.time() < deadline:
            time.sleep(0.05)
        status = seats.quiet("the deleted-unread leg settles")
        evidence["deleted_unread"] = {"resync": status.get("resync")}
        live = _observations(seats.wire)
        _rebuilt(seats, live, head, "F2 deleted-unread leg: after a resync pass that started after the "
                 "deletes, the rebuilt projection equals the live one", evidence["deleted_unread"])
        last = status["resync"]["last"]
        check(last["added"] >= 1 and last["removed"] >= 2,
              "the pass added the unread key and removed the unread removal's keys", last)
    finally:
        seats.stop()


def _f2_interleaving(run, path, work, evidence):
    """EN-32447: a pass starts, K is updated and its event applied between
    pages, and K's page commits later. The final value is the newer one."""
    seats = SeatHost(run, work, path)
    try:
        seats.seats("bulk", "a", 240)
        seats.seats("put", "z-k", "old")
        # Every projector read holds 200 ms: a pass is five pages of 50
        # seats, z-k on the last, and the suite updates z-k between them.
        seats.start(pause_ms=200)
        seats.open()
        seats.attach(resync_every_ms=2000)
        seats.quiet("the interleaving leg's bootstrap catches up")

        def paging():
            running = (seats.status().get("resync") or {}).get("running") or {}
            return running if running.get("pages", 0) >= 1 else None
        running = wait_for(paging, 15, "a resync pass has committed its first page", seats.status)
        if running["pages"] > 2:
            raise RuntimeError(f"the suite missed the window between pages: {running}")
        updated = now_ms()
        head = seats.seats("put", "z-k", "new")["head"]
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})

        def finished():
            last = (seats.status().get("resync") or {}).get("last") or {}
            return last if (last.get("finished_at_ms") or 0) > updated else None
        last = wait_for(finished, 15, "the pass finishes after z-k's update", seats.status)
        check(last["started_at_ms"] < updated, "z-k changed during the pass, between its pages",
              {"pass": last, "updated_at_ms": updated})
        seats.quiet("the interleaving leg settles")
        live = _observations(seats.wire)
        evidence["interleaving"] = {"pass": last, "z-k": live.get(("proofseat.seat", "z-k"))}
        _rebuilt(seats, live, head, "F2 interleaving leg: a page read after an applied update keeps the "
                 "newer value, so the rebuilt projection equals the live one", evidence["interleaving"])
    finally:
        seats.stop()


def rebuild_live(run):
    """projections v1 §8, F2: a rebuilt projection equals the live one. A
    LedgerIngest binding projects cardo-proof's seat model into an
    ingest_only rebuildable document; each leg drives the live projection,
    snapshots its observation nodes by (type, natural key) with payload and
    domain attributes, restarts the host and rebuilds, and the diff must be
    empty."""
    if not (run.p.host_binary and run.p.serves_ledger):
        raise RuntimeError("rebuild_live needs a host binary that serves a ledger")
    evidence = {}
    work = tempfile.mkdtemp(prefix="cardo-f2.", dir="/tmp")
    try:
        with run.front(os.path.join(work, "host.sock")) as path:
            for leg in (_f2_main, _f2_deleted_unread, _f2_interleaving):
                shutil.rmtree(os.path.join(work, "state"), ignore_errors=True)
                for name in ("seats.sqlite", "seats.sqlite-wal", "seats.sqlite-shm", "clock"):
                    if os.path.exists(os.path.join(work, name)):
                        os.unlink(os.path.join(work, name))
                leg(run, path, work, evidence)
    finally:
        shutil.rmtree(work, ignore_errors=True)
        if evidence and run.artifact_dir and not run.break_mode:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            with _evidence(run.artifact_dir, f"rebuild-live-{stamp}") as handle:
                json.dump({"suite": "cardo wire conformance, class rebuild_live (projections v1 §8 F2)",
                           "target": run.p.name, "evidence": evidence}, handle, indent=2)
                handle.write("\n")


def _flag(wire):
    return wire.ok(V.op("document.query"), {V.G: SEATS_DOC, "limit": 1})["result"].get("bootstrapping")


def _flag_events(stream, after_ms=0):
    return [event["detail"]["bootstrapping"] for at, event in stream.of(V.kind("document.bootstrapping"))
            if at >= after_ms and event["detail"][V.G] == SEATS_DOC]


def bootstrapping(run):
    """projections v1 §8, B6: `bootstrapping` is true until every binding
    reports catch-up, then false, and each transition is an event. A
    resumed binding catches up to the head sampled at its attach, so a
    source that stays busy still finishes; an ingest_only document refuses
    any other write."""
    if not (run.p.host_binary and run.p.serves_ledger):
        raise RuntimeError("bootstrapping needs a host binary that serves a ledger")
    evidence = {}
    work = tempfile.mkdtemp(prefix="cardo-b6.", dir="/tmp")
    seats = writer = stream = None
    stop = threading.Event()
    try:
        with run.front(os.path.join(work, "host.sock")) as path:
            seats = SeatHost(run, work, path)
            seats.seats("bulk", "a", 400)
            # Every projector read holds 60 ms: the bootstrap is eight pages.
            wire = seats.start(pause_ms=60)
            stream = Stream(path)
            opened = seats.open()
            check(_flag(wire) is True, "an ingest_only document is bootstrapping from open", opened)
            upsert = {"kind": "upsert", "type": "proofseat.seat", "key": {"seat": "intruder"},
                      "payload": {"seat": "intruder", "status": "live"}}
            doc = {"id": SEATS_DOC, "session": opened["session"], "revision": opened["revision"]}
            wire.refused(run.p.write_op, run.p.fenced(doc, {"edits": [upsert]}), "projection_read_only",
                         "an ingest_only document refuses a write that isn't an ingest run")
            seats.attach()
            during = wait_for(lambda: (lambda s: s if "bootstrap" in (s["cursor"] or {}) else None)(seats.status()),
                              15, "the binding is mid-bootstrap", seats.status)
            check(_flag(wire) is True, "document.query reads bootstrapping: true during a slow bootstrap",
                  during["cursor"])
            wait_for(lambda: False in _flag_events(stream), 30, "a document.bootstrapping {false} event arrives",
                     lambda: {"events": _flag_events(stream), "status": seats.status()})
            check(_flag_events(stream) == [True, False],
                  "the flag's two transitions are events: {true} at open, then one {false}",
                  _flag_events(stream))
            check(_flag(wire) is False, "after the event, document.query reads bootstrapping: false")
            # Resume from a stored cursor behind a backlog, with a writer that
            # outpaces ingest: the target is the head at the attach.
            wire.ok("ingest.detach", {V.G: SEATS_DOC, "binding": "seats"})
            check(_flag(wire) is True, "with no binding left, the ingest_only document is bootstrapping again")
            seats.seats("bulk", "b", 400)
            binary = os.path.join(REPO, "target", "debug", run.p.host_binary)
            mark = now_ms()
            resumed = seats.attach()
            check(resumed["resumed"] is True, "the binding re-attaches resumed", resumed)
            check(_flag(wire) is True, "a resumed binding is bootstrapping until it reaches its target")
            status = wait_for(lambda: (lambda s: s if s["catch_up_target"] else None)(seats.status()),
                              15, "the resumed binding samples its catch-up target", seats.status)
            target = status["catch_up_target"]

            # From now on the source outpaces ingest (about 1000 rows a second
            # against 20 rows a read held 60 ms), so every batch is full.
            def write():
                n = 0
                while not stop.is_set():
                    _seats(binary, seats.ledger, "bulk", f"c{n}", 50)
                    n += 1
                    time.sleep(0.03)
            writer = threading.Thread(target=write, daemon=True)
            writer.start()
            behind = status["cursor"]["seq"] < target["seq"]
            check(not behind or _flag(wire) is True,
                  "a call that leaves the cursor before the target keeps bootstrapping true",
                  {"cursor": status["cursor"], "target": target})

            def cleared():
                if False not in _flag_events(stream, mark):
                    return None
                return seats.status()
            status = wait_for(cleared, 15,
                              "the flag clears once the cursor reaches the catch-up target, while the source "
                              "stays busy", lambda: {"events": _flag_events(stream, mark), "status": seats.status(),
                                                     "head": seats.head()})
            evidence["resume"] = {"target": target, "cleared_at": status["cursor"], "head": seats.head()}
            check(status["cursor"]["seq"] >= target["seq"], "it cleared at or past the target",
                  evidence["resume"])
            stop.set()
            writer.join(30)
            # A second binding's attach turns the ready document back at once.
            mark = now_ms()
            seats.attach(binding="seats2")
            check(_flag(wire) is True, "after a second binding's attach, document.query reads true")
            wait_for(lambda: _flag_events(stream, mark)[:1] == [True], 5,
                     "a second binding's attach emits document.bootstrapping {true} at once",
                     lambda: _flag_events(stream, mark))
    finally:
        stop.set()
        if writer is not None:
            writer.join(30)
        if stream is not None:
            stream.close()
        if seats is not None:
            seats.stop()
        shutil.rmtree(work, ignore_errors=True)
        if evidence and run.artifact_dir and not run.break_mode:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            with _evidence(run.artifact_dir, f"bootstrapping-{stamp}") as handle:
                json.dump({"suite": "cardo wire conformance, class bootstrapping (projections v1 §8 B6)",
                           "target": run.p.name, "evidence": evidence}, handle, indent=2)
                handle.write("\n")


# Both serve their own host with a ledger, as ingest_ledger does. F2 has a
# break per leg, each red on its own leg's claim (projections v1 §8).
DURABLE_CLASSES.extend(["rebuild_live", "bootstrapping"])
V2_CLASSES.extend([rebuild_live, bootstrapping])
RED_CLASSES.extend(["rebuild_live", "bootstrapping"])
# A red class with several breaks: (mode, the class assertion it must fail on).
RED_LEGS = {
    "discovery": [("discovery", ""),
                  ("discovery_errors", "every observed refusal code is declared in discovery")],
    "rebuild_live": [("skip_sweep", "F2 main leg"), ("no_resync", "F2 deleted-unread leg"),
                     ("snapshot_pages", "F2 interleaving leg")],
    "bootstrapping": [("more_means_caught_up", "the flag clears once the cursor reaches the catch-up target")],
}


# --- keyed targets in upsert (T-12184, cardo-ingest-v1 §2.1) ---------------------
#
# The seat projector writes by natural key only. Each runtime upsert names
# its seat as its `proofseat.lineage` parent and as its `seat_ref` domain
# reference, both as {type, key} targets the kernel resolves to the seat's id.

LINEAGE = "proofseat.lineage"
SEAT_TYPE, RUNTIME_TYPE = "proofseat.seat", "proofseat.runtime"
CURSOR_ID = "ingest-cursor:seats"


def _seat_nodes(wire, doc=SEATS_DOC):
    """The seat and runtime nodes by (kind, natural key), whole."""
    nodes = wire.ok(V.op("document.inspect"), {V.G: doc})["result"]["nodes"]
    return {(n["type"].split(".")[1], n["payload"][n["type"].split(".")[1]]): n
            for n in nodes if n["type"] in (SEAT_TYPE, RUNTIME_TYPE)}


def _parent(node):
    return ((node.get("hierarchies") or {}).get(LINEAGE) or {}).get("parent")


def _lineage(nodes):
    """Each runtime's parent and `seat_ref` reference, as seat keys."""
    seat_of = {node["id"]: key for (kind, key), node in nodes.items() if kind == "seat"}
    return {key: {"parent": seat_of.get(_parent(node), _parent(node)),
                  "seat": seat_of.get(node["domain_attributes"].get("seat_ref"), node["domain_attributes"].get("seat_ref"))}
            for (kind, key), node in nodes.items() if kind == "runtime"}


def _keyed(run, name, leg):
    """Serve a seat host on a fresh model in its own work dir and run `leg`."""
    if not (run.p.host_binary and run.p.serves_ledger):
        raise RuntimeError(f"{name} needs a host binary that serves a ledger")
    evidence = {}
    work = tempfile.mkdtemp(prefix="cardo-keyed.", dir="/tmp")
    seats = None
    try:
        with run.front(os.path.join(work, "host.sock")) as path:
            seats = SeatHost(run, work, path)
            leg(seats, path, evidence)
    finally:
        if seats is not None:
            seats.stop()
        shutil.rmtree(work, ignore_errors=True)
        if evidence and run.artifact_dir and not run.break_mode:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            with _evidence(run.artifact_dir, f"{name.replace('_', '-')}-{stamp}") as handle:
                json.dump({"suite": f"cardo wire conformance, class {name} (T-12184, ingest v1 §2.1)",
                           "target": run.p.name, "evidence": evidence}, handle, indent=2)
                handle.write("\n")


def _settle(seats, claim, mark):
    """Wake the binding and wait for a run that settled after `mark`."""
    seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})

    def settled():
        seats.alive()
        status = seats.status()
        last = status["last_run"] or {}
        if status["runs"]["started"] != status["runs"]["settled"] or (last.get("settled_at_ms") or 0) < mark:
            return None
        return status
    return wait_for(settled, 30, claim, seats.status)


def keyed_one_batch(run):
    """G1 and G2: one ingest batch upserts seats and then their runtimes,
    keyed to their seat, and commits; readback shows each runtime under its
    seat with its `seat_ref` reference holding the seat's id, payload keys as
    they were. Re-running the identical batch changes no observation node:
    the receipt creates, touches and deletes only the cursor, and a query
    subscriber gets no diff."""
    def leg(seats, path, evidence):
        seats.seats("put", "s-1", "live")
        seats.seats("runtime", "s-1", "r-1", "live")
        seats.seats("runtime", "s-1", "r-2", "idle")
        seats.seats("put", "s-2", "live")
        seats.seats("runtime", "s-2", "r-3", "live")
        wire = seats.start()
        events = Stream(path)
        subscribers = []
        try:
            seats.open()
            seats.attach()
            seats.quiet("the keyed bootstrap catches up")
            nodes = _seat_nodes(wire)
            ids = {key: node["id"] for key, node in nodes.items()}
            created = [d for _, e in events.of("receipt") for d in [e.get("detail") or {}]
                       if d.get(V.G) == SEATS_DOC and set(ids.values()) <= set(d.get("created") or [])]
            evidence["g1"] = {"lineage": _lineage(nodes), "receipt": created[:1]}
            check(len(created) == 1, "G1: one ingest run's receipt creates both seats and all three runtimes",
                  [d for _, e in events.of("receipt") for d in [e.get("detail")]])
            check(_lineage(nodes) == {"r-1": {"parent": "s-1", "seat": "s-1"},
                                      "r-2": {"parent": "s-1", "seat": "s-1"},
                                      "r-3": {"parent": "s-2", "seat": "s-2"}},
                  "G1: each runtime is linked under its seat and its seat reference holds the seat's id",
                  {key: (_parent(n), n["domain_attributes"].get("seat_ref")) for key, n in nodes.items()})
            check(all(nodes[("runtime", r)]["domain_attributes"]["seat_ref"] == ids[("seat", s)]
                      for r, s in (("r-1", "s-1"), ("r-3", "s-2"))),
                  "G1: the stored reference is the seat's node id", ids)
            check(all(_parent(nodes[("seat", s)]) is None for s in ("s-1", "s-2")),
                  "G1: a seat is a root of the lineage", nodes[("seat", "s-1")])
            check({key: n["payload"] for key, n in nodes.items()} == _seat_model(seats.ledger),
                  "G1: the payload key fields are unchanged", {key: n["payload"] for key, n in nodes.items()})
            check(all(n["domain_attributes"].get("source") == "seats" for n in nodes.values()),
                  "G1: ingest still stamps source", [n["domain_attributes"] for n in nodes.values()])
            # G2: rows re-naming s-1 and its runtimes, whose state is unchanged.
            for type_name in (SEAT_TYPE, RUNTIME_TYPE):
                stream = Stream(path, {V.G: SEATS_DOC, "type": type_name}, op="query.subscribe")
                check(stream.response.get("ok") is True, "query.subscribe on a proofseat type", stream.response)
                subscribers.append(stream)
            mark = now_ms()
            seats.seats("put", "s-1", "live")
            _settle(seats, "G2: the replayed batch settles", mark)
            seats.quiet("G2: the replay catches up")
            receipt = wait_for(lambda: next((d for at, e in events.of("receipt") if at >= mark
                                             for d in [e.get("detail") or {}] if d.get(V.G) == SEATS_DOC),
                                            None), 15, "G2: the replay's receipt arrives", lambda: events.events[-3:])
            time.sleep(0.5)
            after = _seat_nodes(wire)
            evidence["g2"] = {"receipt": receipt, "diffs": [len(s.diffs()) for s in subscribers]}
            check(not receipt.get("created") and not receipt.get("deleted")
                  and (receipt.get("touched") or []) == [CURSOR_ID],
                  "G2: the replay's receipt creates, touches and deletes nothing but the cursor node", receipt)
            moved = {f"{k[0]} {k[1]}": {"before": nodes.get(k), "after": after.get(k)}
                     for k in set(nodes) | set(after) if nodes.get(k) != after.get(k)}
            check(not moved, "G2: no observation node changed: id, payload, links and updated revision stand",
                  dict(list(moved.items())[:2]))
            check(all(not s.diffs() for s in subscribers), "G2: a query subscriber gets no diff from the replay",
                  [s.diffs() for s in subscribers])
        finally:
            for stream in [events, *subscribers]:
                stream.close()
    _keyed(run, "keyed_one_batch", leg)


def keyed_unknown_target(run):
    """G3: an upsert whose target has no live node refuses the batch
    unknown_target, naming the edit and the path, the type and the key. A
    batch that upserts the parent after its child is refused too."""
    def leg(seats, path, evidence):
        seats.seats("put", "s-1", "live")
        seats.start()
        seats.open()
        seats.attach()
        seats.quiet("the bootstrap catches up")
        # a. r-g's seat was never put: the row names both, so the batch is
        #    [remove_by_key ghost (nothing), upsert r-g under ghost].
        mark = now_ms()
        seats.seats("runtime", "ghost", "r-g", "live")
        status = _settle(seats, "the run naming an absent seat settles", mark)
        error = status["last_error"] or {}
        evidence["absent"] = error
        message = error.get("message") or ""
        check(error.get("code") == "unknown_target" and "edits[1].hierarchies.proofseat.lineage.parent" in message
              and SEAT_TYPE in message and '"ghost"' in message,
              "G3: an upsert whose parent seat is absent refuses unknown_target, naming edits[1], the path "
              "hierarchies.proofseat.lineage.parent, the type and the key", status)
        check(("runtime", "r-g") not in _seat_nodes(seats.wire), "G3: the refused batch committed nothing")
        # Once the seat exists, the same rows commit.
        seats.seats("put", "ghost", "live")
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
        seats.quiet("the binding recovers once the seat exists")
        check(_lineage(_seat_nodes(seats.wire)).get("r-g") == {"parent": "ghost", "seat": "ghost"},
              "the recovered run places r-g under its seat", _lineage(_seat_nodes(seats.wire)))
        # b. Child before parent in one batch: no forward targets.
        mark = now_ms()
        seats.seats("runtime-first", "s-f", "r-f", "live")
        status = _settle(seats, "the child-first run settles", mark)
        error = status["last_error"] or {}
        evidence["forward"] = error
        message = error.get("message") or ""
        check(error.get("code") == "unknown_target" and "edits[0].hierarchies.proofseat.lineage.parent" in message
              and '"s-f"' in message,
              "G3: a batch that upserts the parent after its child refuses unknown_target at edits[0]", status)
        nodes = _seat_nodes(seats.wire)
        check(("seat", "s-f") not in nodes and ("runtime", "r-f") not in nodes,
              "G3: the child-first batch committed nothing", sorted(nodes))
    _keyed(run, "keyed_unknown_target", leg)


def _rows_after(ledger, seq):
    conn = sqlite3.connect(f"file:{ledger}?mode=ro", uri=True)
    try:
        return [(kind, json.loads(identity)) for kind, identity in
                conn.execute("SELECT kind, identity FROM cardo_ledger_rows WHERE ledger = 'seats' AND seq > ?"
                             " ORDER BY seq", (seq,))]
    finally:
        conn.close()


def keyed_cascade(run):
    """G4: removing a seat in the ledger appends one row naming the seat,
    and its runtimes leave the document through their `seat_ref` reference's
    on_delete: cascade."""
    def leg(seats, path, evidence):
        seats.seats("put", "s-1", "live")
        seats.seats("runtime", "s-1", "r-1", "live")
        seats.seats("runtime", "s-1", "r-2", "live")
        seats.seats("put", "s-2", "live")
        seats.seats("runtime", "s-2", "r-3", "live")
        seats.start()
        seats.open()
        seats.attach()
        seats.quiet("the bootstrap catches up")
        check({("runtime", "r-1"), ("runtime", "r-2")} <= set(_seat_nodes(seats.wire)),
              "s-1's runtimes are projected", sorted(_seat_nodes(seats.wire)))
        head = seats.head()
        # Taken before the write: the ledger driver's own poll (250 ms) can
        # settle the removal before the wake below, and that run is the one
        # `quiet` must count.
        mark = now_ms()
        seats.seats("remove", "s-1")
        rows = _rows_after(seats.ledger, head)
        evidence["rows"] = rows
        check(rows == [("seat.removed", {"seat": "s-1"})], "G4: a removed seat appends one row, naming the seat only",
              rows)
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
        status = seats.quiet("the removal settles", after_ms=mark)
        nodes = _seat_nodes(seats.wire)
        evidence["after"] = {"projected": sorted(nodes), "last_error": status["last_error"]}
        check(not {("seat", "s-1"), ("runtime", "r-1"), ("runtime", "r-2")} & set(nodes)
              and {("seat", "s-2"), ("runtime", "r-3")} <= set(nodes),
              "G4: removing a seat removes its runtimes through on_delete: cascade, with no per-runtime row",
              sorted(nodes))
    _keyed(run, "keyed_cascade", leg)


def keyed_relink(run):
    """G5: re-upserting a runtime under another seat moves it, with its id
    and its `seat_ref` reference following."""
    def leg(seats, path, evidence):
        seats.seats("put", "s-1", "live")
        seats.seats("put", "s-2", "live")
        seats.seats("runtime", "s-1", "r-1", "live")
        seats.start()
        seats.open()
        seats.attach()
        seats.quiet("the bootstrap catches up")
        before = _seat_nodes(seats.wire)
        check(_lineage(before)["r-1"] == {"parent": "s-1", "seat": "s-1"}, "r-1 starts under s-1",
              _lineage(before))
        mark = now_ms()
        seats.seats("runtime", "s-2", "r-1", "live")
        seats.wire.ok("ingest.wake", {V.G: SEATS_DOC, "binding": "seats"})
        seats.quiet("the move settles", after_ms=mark)
        after = _seat_nodes(seats.wire)
        evidence["lineage"] = {"before": _lineage(before), "after": _lineage(after)}
        check(_lineage(after)["r-1"] == {"parent": "s-2", "seat": "s-2"}
              and after[("runtime", "r-1")]["id"] == before[("runtime", "r-1")]["id"],
              "G5: re-upserting r-1 under s-2 moves it, keeping its id", evidence["lineage"])
    _keyed(run, "keyed_relink", leg)


# Each serves its own seat host with a ledger, as ingest_ledger does.
KEYED_CLASSES = [keyed_one_batch, keyed_unknown_target, keyed_cascade, keyed_relink]
DURABLE_CLASSES.extend(f.__name__ for f in KEYED_CLASSES)
V2_CLASSES.extend(KEYED_CLASSES)


# --- perf (wire v2 §14) ------------------------------------------------------------

PERF_INSPECTS = 5
# The classes whose red proof serves the target's own redproof build, so they
# prove red only where the suite has one (Profile.redproof_host).
REDPROOF_HOST_CLASSES = ["perf"]


def _perf(path, claim):
    """One perf.snapshot on a fresh connection, which then closes."""
    wire = Wire(path)
    try:
        result = wire.ok("perf.snapshot")["result"]
    finally:
        wire.sock.close()
    check(isinstance(result, dict) and {"taken_at_ms", "uptime_ms", "process", "spans", "ticks"} <= set(result)
          and isinstance(result["process"], dict) and isinstance(result["spans"], dict),
          f"{claim} is {{taken_at_ms, uptime_ms, process, spans, ticks}}",
          sorted(result) if isinstance(result, dict) else result)
    for name, span in result["spans"].items():
        check({"count", "total_us", "max_us"} <= set(span) and span["max_us"] <= span["total_us"],
              f"{claim}: span {name} includes {{count, total_us, max_us}} with max_us <= total_us", span)
        if "cpu_total_us" in span or "cpu_max_us" in span:
            check(0 <= span.get("cpu_max_us", -1) <= span.get("cpu_total_us", -1),
                  f"{claim}: span {name} has paired cumulative CPU fields", span)
    return result


def _perf_leg(run, path):
    """Snapshot A on R1; S subscribed to the class's document; one write and
    PERF_INSPECTS inspects on W; snapshot B on a fresh R2. Answers (A, B).
    W writes first and inspects after S has the write's event, then makes one
    more call: each span lands after its reply line is written, so a later
    reply on the same connection is what puts the last inspect's span in B."""
    w = Run(Wire(path), run.p, run.workdir, path)
    stream = None
    try:
        doc = w.doc("perf")
        a = _perf(path, "snapshot A")
        stream = Stream(path, {V.GS: [doc["id"]], "kinds": ["receipt"]})
        check(stream.response.get("ok") is True, "S subscribes to the class's document", stream.response)
        w.commit(doc, "perf-1")
        wait_for(lambda: stream.of("receipt"), 15, "S receives the write's event", lambda: stream.events[-3:])
        for _ in range(PERF_INSPECTS):
            w.wire.ok(V.op("document.inspect"), {V.G: doc["id"]})
        w.wire.ok(run.p.discover_op)
        b = _perf(path, "snapshot B")
        return a, b
    finally:
        if stream is not None:
            stream.close()
        w.wire.sock.close()


def perf(run):
    """wire v2 §14: a kernel's perf.snapshot counts every promised span
    process-wide (a fresh connection reads what the others did), never
    resets, and is discovered as a read with no document."""
    p = run.p
    operation = _named(_discover(run)["operations"]).get("perf.snapshot")
    check(operation is not None and (operation.get("fences_on"), operation.get("effect")) == (NONE, READ)
          and not (operation.get("input") or {}).get("fields"),
          "registry.discover lists perf.snapshot as a read with no document and no input fields", operation)
    if run.break_mode not in HOST_BREAKS:
        a, b = _perf_leg(run, run.socket_path)
    else:
        binary = os.path.join(REPO, "target", "debug", p.host_binary + "-redproof")
        if not os.path.exists(binary):
            raise RuntimeError(f"no {binary}: build it before proving perf red")
        # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
        work = tempfile.mkdtemp(prefix="cardo-perf.", dir="/tmp")
        host_socket = os.path.join(work, "host.sock")
        env = dict(os.environ, CARDO_RUNTIME_BREAK=run.break_mode, CARDO_PROOF_BREAK=run.break_mode)
        host = None
        try:
            host = run.p.serve_host(p.serve_argv(binary, host_socket, os.path.join(work, "state")),
                        os.path.join(work, "host.log"), env)
            with run.front(host_socket) as path:
                a, b = _perf_leg(run, path)
        finally:
            if host is not None:
                host.stop()
            shutil.rmtree(work, ignore_errors=True)

    def count(snapshot, name):
        return snapshot["spans"].get(name, {}).get("count", 0)  # a span missing counts as 0

    def grew(name, by, claim):
        check(count(b, name) >= count(a, name) + by, claim,
              {"span": name, "a": a["spans"].get(name), "b": b["spans"].get(name), "at_least": by})

    grew("op." + V.op("document.inspect"), PERF_INSPECTS, "inspect calls are counted")
    grew("commit", 1, "the write's commit is counted")
    grew("subscription.deliver", 1, "the write's delivery to S is counted")
    grew("op.perf.snapshot", 1, "snapshot A is counted")
    check(b["process"].get("cpu_ms", -1) >= a["process"].get("cpu_ms", 0) >= 0,
          "process.cpu_ms never falls", {"a": a["process"], "b": b["process"]})
    check(b["uptime_ms"] > a["uptime_ms"], "uptime_ms grows", {"a": a["uptime_ms"], "b": b["uptime_ms"]})


V2_CLASSES.append(perf)
RED_CLASSES.append("perf")
HOST_BREAKS.add("no_span")
RED_BREAKS["perf"] = "no_span"
RED_CLAIMS["perf"] = "inspect calls are counted"


# --- projection cells -----------------------------------------------------------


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


# --- aspd cell (agent-spaces T-11835) ----------------------------------------------


def _aspd_rows(run, node_type, where=None):
    args = {V.G: "aspd", "type": node_type}
    if where:
        args["where"] = where
    return run.wire.ok(V.op("document.query"), args)["result"]["rows"]


def _aspd_op(run, op):
    rows = _aspd_rows(run, "aspd.op", {"op": op})
    return rows[0]["payload"] if rows else {"op": op, "native": 0, "relayed": 0, "upstreamFailed": 0}


def aspd_projection(run):
    """raspd's own document over the rows raspd produces, driven only by aspc
    traffic into the suite's raspd and its fake Bun: the serving release;
    native, relayed and upstream_failed counts per op; compile rows named by
    the plans Bun answered; one commit per drained batch; document.query
    where and order; a query.subscribe diff; events.subscribe resume over
    those commits; and the upstream-health transition when Bun goes away
    and comes back."""
    p, wire, kernel = run.p, run.wire, run.socket_path
    with open(os.path.join(p.release, "release.json")) as handle:
        release = json.load(handle)

    # 1. The serving release, and the raspd that answers version.
    service = wait_for(lambda: _aspd_rows(run, "aspd.service"), 10, "the aspd document carries its service row")
    service = service[0]["payload"]
    check(service["releaseId"] == release["releaseId"] and service["sourceCommit"] == release["sourceCommit"]
          and service["role"] == "front", "the service row names the serving release", service)
    front = p.aspc(kernel, "version")["result"]["frontDoor"]
    check(front["name"] == "raspd" and front["sourceCommit"] == service["raspdSourceCommit"],
          "the service row names the raspd that answers version", [front, service])

    # 2. Native vs relayed, per op.
    ops = ["aspc.hello", "health", "aspc.resolveRuntimeDeclaration", "aspc.compileHarnessInvocation"]

    # raspd's own document picks up aspc traffic on its wake poll (250 ms),
    # so a request an earlier cell sent (perf's `health`) may land after this
    # cell starts. Take the baseline only once the counts hold still for
    # longer than that poll; otherwise the delta below is off by that request.
    def settled_counts():
        first = {op: _aspd_op(run, op) for op in ops}
        time.sleep(0.4)
        second = {op: _aspd_op(run, op) for op in ops}
        return second if second == first else None
    base = wait_for(settled_counts, 10, "the aspd op counts hold still before the baseline read",
                    lambda: {op: _aspd_op(run, op) for op in ops})
    hello = {"clientInfo": {"name": "wiresuite"}, "protocolVersions": ["aspc/0.1"]}
    for _ in range(2):
        check(p.aspc(kernel, "aspc.hello", hello)["result"]["protocolVersion"] == "aspc/0.1", "hello answers", None)
    for _ in range(3):
        p.aspc(kernel, "health")
    check(p.aspc(kernel, "aspc.resolveRuntimeDeclaration")["result"] == {"ok": True}, "resolve is relayed", None)
    compiles = [f"wiresuite-{uuid.uuid4().hex[:8]}-{n}" for n in range(2)]
    for compile_id in compiles:
        reply = p.aspc(kernel, "aspc.compileHarnessInvocation", {"compileRequest": {"identity": {"runtimeId": compile_id}}})
        check(reply["result"]["plan"]["compileId"] == compile_id, "the compile is relayed", reply)
    delta = {"aspc.hello": ("native", 2), "health": ("native", 3), "aspc.resolveRuntimeDeclaration": ("relayed", 1),
             "aspc.compileHarnessInvocation": ("relayed", 2)}

    def counted():
        now = {op: _aspd_op(run, op) for op in ops}
        return now if all(now[op][field] == base[op][field] + n and now[op]["upstreamFailed"] == base[op]["upstreamFailed"]
                          for op, (field, n) in delta.items()) else None
    wait_for(counted, 10, "each op counts what raspd served natively and what Bun answered",
             lambda: {op: _aspd_op(run, op) for op in ops})

    # 3. Compile rows, named by the plans Bun answered.
    for compile_id in compiles:
        rows = _aspd_rows(run, "aspd.compile", {"compileId": compile_id})
        check(len(rows) == 1 and rows[0]["payload"]["planHash"] == f"sha256:{compile_id}"
              and rows[0]["payload"]["recipe"] == "fake-recipe" and rows[0]["payload"]["outcome"] == "ok"
              and rows[0]["payload"]["servedBy"] == "bun", "a compile row carries its plan's id, hash and recipe", rows)

    # 4. Order on a numeric path.
    ordered = wire.ok(V.op("document.query"), {V.G: "aspd", "type": "aspd.op",
                                         "order": [{"field": "native", "dir": "desc"}]})["result"]["rows"]
    natives = [row["payload"]["native"] for row in ordered]
    check(len(natives) >= len(ops) and natives == sorted(natives, reverse=True),
          "order desc on native orders numerically", natives)

    # 5. query.subscribe: a health request yields a diff upserting its row.
    stream = Stream(kernel, {V.G: "aspd", "type": "aspd.op", "where": {"op": "health"}},
                    op="query.subscribe")
    try:
        check(stream.response.get("ok") is True, "query.subscribe succeeds", stream.response)
        before = stream.response["result"]["rows"][0]["payload"]["native"]
        p.aspc(kernel, "health")
        diff = wait_for(lambda: stream.diffs() and stream.diffs()[0], 10, "a health request yields a diff",
                        lambda: stream.events)
        check([row["payload"]["native"] for row in diff.get("upsert", [])] == [before + 1] and diff.get("remove") == [],
              "the diff upserts the health row, one more native", diff)
    finally:
        stream.close()

    # 6. events.subscribe resumes the receipts after a cursor.
    cursor = wire.ok("resync")["result"]["cursor"]
    for n in range(3):
        target = _aspd_op(run, "health")["native"] + 1
        p.aspc(kernel, "health")
        wait_for(lambda: _aspd_op(run, "health")["native"] == target, 10, f"health request {n} commits")
    resumed = Stream(kernel, {"after": cursor, V.GS: ["aspd"], "kinds": ["receipt"]})
    try:
        check(resumed.response.get("ok") is True and resumed.response["result"].get("replayed", 0) >= 3,
              "events.subscribe {after} replays the receipts since", resumed.response)
        receipts = wait_for(lambda: len(resumed.of("receipt")) >= 3 and resumed.of("receipt"), 5,
                            "the replayed receipts arrive", lambda: resumed.events)
        revisions = [event["detail"]["revision_after"] for _, event in receipts]
        check(revisions == sorted(set(revisions)), "replayed receipts are in commit order", revisions)
    finally:
        resumed.close()

    # 7. A batch answered before the wake commits once.
    doc = run.doc("projection")
    before = p.binding(wire)["runs"]["settled"]
    for _ in range(4):
        p.aspc(kernel, "health")
    p.aspc(kernel, "aspc.compileHarnessInvocation", {"compileRequest": {"identity": {"runtimeId": compiles[0] + "-b"}}})
    wire.ok("ingest.wake", {V.G: doc["id"], "binding": p.BINDING})
    p.settle(wire, "the batch is ingested", runs=before + 1)
    revision = wire.ok(V.op("document.inspect"), {V.G: doc["id"]})["result"]["revision"]
    check(revision == doc["revision"] + 1 and p.binding(wire)["runs"]["settled"] == before + 1,
          "a drained batch of five requests commits exactly once", {"before": doc["revision"], "after": revision})

    # 8. Bun goes away and comes back.
    up = _aspd_rows(run, "aspd.upstream")[0]["payload"]
    failed = _aspd_op(run, "aspc.resolveRuntimeDeclaration")["upstreamFailed"]
    p.fake.stop()
    try:
        refused = p.aspc(kernel, "aspc.resolveRuntimeDeclaration")
        check(refused.get("error", {}).get("data", {}).get("reason") == "upstream_unavailable",
              "with Bun gone, a forwarded request is refused upstream_unavailable", refused)
        wait_for(lambda: (lambda u: u["state"] == "unavailable" and u["failures"] == up["failures"] + 1)(
            _aspd_rows(run, "aspd.upstream")[0]["payload"]), 10, "the upstream row turns unavailable",
            lambda: _aspd_rows(run, "aspd.upstream"))
        check(_aspd_op(run, "aspc.resolveRuntimeDeclaration")["upstreamFailed"] == failed + 1,
              "the op counts the upstream failure", _aspd_op(run, "aspc.resolveRuntimeDeclaration"))
        check(p.aspc(kernel, "health")["result"]["degraded"] == ["upstream_unavailable"],
              "health names the unavailable upstream", None)
    finally:
        p.fake.start()
    check(p.aspc(kernel, "aspc.resolveRuntimeDeclaration")["result"] == {"ok": True}, "Bun answers again", None)
    wait_for(lambda: _aspd_rows(run, "aspd.upstream")[0]["payload"]["state"] == "healthy", 10,
             "the upstream row turns healthy again", lambda: _aspd_rows(run, "aspd.upstream"))


# --- driver ----------------------------------------------------------------------


def break_proxy(listen, upstream, mode, write_op):
    """break_proxy.py --mode <mode> in front of `upstream`, serving on
    `listen`; None when it never prints its ready line."""
    proxy = subprocess.Popen(
        [sys.executable, os.path.join(REPO, "conformance", "break_proxy.py"), "--listen", listen,
         "--upstream", upstream, "--mode", mode, "--write-op", write_op] + (["--protocol", "3"] if V.v3 else []),
        stdout=subprocess.PIPE, text=True)
    if '"serving"' in (proxy.stdout.readline() or ""):
        return proxy
    proxy.kill()
    proxy.wait()
    return None


# --- owner routing (wire v2 §15) ---------------------------------------------------


def routing(run):
    """Two owners, one socket; selection is the only address."""
    if V.v3:
        return _routing_v3(run)
    binary = os.path.join(REPO, "target", "debug", "cardo-proof")
    env = None
    with tempfile.TemporaryDirectory(prefix="cr-route-", dir="/tmp") as work:
        upstream = os.path.join(work, "host.sock")
        host = run.p.serve_host([binary, "serve", "--socket", upstream, "--routed"], os.path.join(work, "host.log"), env)
        try:
            with run.front(upstream) as path:
                with contextlib.ExitStack() as stack:
                    def wire(owner=None):
                        w = Wire(path)
                        stack.callback(w.file.close)
                        stack.callback(w.sock.close)
                        if owner:
                            w.ok("owner.select", {"name": owner})
                        return w
                    a, b = wire("a"), wire("b")
                    # Grade the isolation claim before any unknown-name or
                    # rebinding check: the swallow-select break dies here.
                    before_a = a.ok("resync")["result"]
                    before_b = b.ok("resync")["result"]
                    check(before_a["host_incarnation"] != before_b["host_incarnation"],
                          "routing isolation: selected owners have distinct incarnations", [before_a, before_b])
                    inventory = wire().ok("owner.list")["result"]
                    check(inventory == {"owners": [{"name": "a", "started": True},
                                                   {"name": "b", "started": True}], "default": "a"},
                          "owner.list reports inventory and default", inventory)
                    check(wire().ok("resync")["result"]["host_incarnation"] == before_a["host_incarnation"],
                          "unselected connections use default a")
                    runs = []
                    for name, w in [("a", a), ("b", b)]:
                        docs = os.path.join(work, name)
                        os.makedirs(docs)
                        p = CardoProfile(docs)
                        r = Run(w, p, docs, path)
                        runs.append((r, p.open(w, "same-document")))
                    ra, da = runs[0]
                    rb, db = runs[1]
                    for w, provider in [(a, "cardo"), (b, "nvext")]:
                        rows = w.ok("registry.discover")["result"]["operations"]
                        rows = [row for row in rows if row["name"] == V.op("document.inspect")]
                        check(len(rows) == 1 and rows[0]["provider"] == provider,
                              "routing inspect discovery: selected owner provider", rows)
                    builtin = a.ok(V.op("document.inspect"), {V.G: "same-document"})["result"]
                    check(all(key in builtin for key in (V.G, "session", "revision", "registry_generation", "nodes")),
                          "routing inspect fallback: cardo shape", builtin)
                    # The worker fixture returns an empty batch; use a separate
                    # document so its receipt cannot move the isolation fence.
                    rb.p.open(b, "inspect-probe")
                    product = b.ok(V.op("document.inspect"), {V.G: "inspect-probe", "target": "current", "probe": {"dialect": [1, True]}})["result"]
                    check(product == {"owner": "b", "arguments": {"probe": {"dialect": [1, True]}}},
                          "routing owner inspect: declared shape and arguments", product)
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
                    check("only-b" not in ra.state(da)[2] and "only-b" in {node["id"] for node in after_b[V.GS][db["id"]]["nodes"]},
                          "routing isolation: identical document ids remain owner local")
                    b.refused("owner.select", {"name": "missing"}, "owner_unknown", "unknown owner")
                    check(b.ok("resync")["result"]["host_incarnation"] == before_b["host_incarnation"],
                          "failed selection retains binding")
                    b.ok("owner.select", {"name": "a"})
                    check(b.ok("resync")["result"]["host_incarnation"] == before_a["host_incarnation"],
                          "request connection rebinds")
                    b.ok("owner.select", {"name": "b"})
                    # No concurrent reader: inspect the old terminator, reply,
                    # and new subscription in exact wire order.
                    rebinding = Stream(path, {"kinds": ["receipt"]}, read=False, owner="a")
                    stack.callback(rebinding.close)
                    rw = rebinding.wire
                    rw.sock.settimeout(5)
                    rw.refused("owner.select", {"name": "missing"}, "owner_unknown", "failed subscribed selection")
                    closed = rw.line(json.dumps({"id": "rebind", "op": "owner.select", "args": {"name": "b"}}))
                    check(closed == {"event": {"kind": "closed"}}, "old stream closes before select reply", closed)
                    reply = Wire.observe(json.loads(rw.file.readline()))
                    check(reply == {"id": "rebind", "ok": True, "result": {"name": "b"}}, "rebind answers after closure", reply)
                    rw.ok("events.subscribe", {"kinds": ["receipt"]})
                    rb.commit(db, "after-rebind")
                    event = Wire.observe(json.loads(rw.file.readline()))
                    check(event.get("event", {}).get("detail", {}).get("revision_after") == db["revision"],
                          "new subscription observes selected owner after rebind", event)

                    # r2's four product claims. Host operations never select
                    # an owner, even on the fixture with a default.
                    host_wire = wire()
                    host_result = host_wire.call("routed.inventory")
                    catalog = host_wire.ok("registry.discover")["result"]
                    check(host_result.get("ok") is True and any(
                        op["name"] == "routed.inventory" and op["provider"] == "routed"
                        for op in catalog["operations"]),
                        "routing host operations: answer and discover before selection", [host_result, catalog])
                    labelled = wire()
                    labelled.ok("owner.select", {"name": "b", "client": "presence-r2"})
                    attached = host_wire.ok("owner.list")["result"]["owners"]
                    labelled.file.close()
                    labelled.sock.close()
                    deadline = time.time() + 3
                    while True:
                        released = host_wire.ok("owner.list")["result"]["owners"]
                        if not any("presence-r2" in row.get("attached", []) for row in released) or time.time() >= deadline:
                            break
                        time.sleep(0.02)
                    check(any(row["name"] == "b" and "presence-r2" in row.get("attached", []) for row in attached)
                          and not any("presence-r2" in row.get("attached", []) for row in released),
                          "routing selection metadata: label attached then released on disconnect", [attached, released])
                    refused = host_wire.call("owner.select", {"name": "missing"})
                    # owner_required is checked on the no-default fixture below.
                    selection_details = refused.get("error", {}).get("details")
                    retiring = Stream(path, {"kinds": ["receipt"]}, read=False, owner="b")
                    stack.callback(retiring.close)
                    retiring.wire.sock.settimeout(3)
                    host_wire.ok("routed.retire", {"name": "b"})
                    try:
                        closed = Wire.observe(json.loads(retiring.wire.file.readline()))
                    except (OSError, ValueError):
                        closed = None
                    retired = b.call("resync")
                    other = a.call("resync")
                    check(closed == {"event": {"kind": "closed"}} and
                          retired.get("error", {}).get("code") == "owner_retired" and
                          retired.get("error", {}).get("details") == {"name": "b"} and other.get("ok") is True,
                          "routing owner retirement: closes subscription, refuses retired owner, preserves other owner",
                          [closed, retired, other])
                    host_wire.ok("routed.revive", {"name": "b"})
                    names = [row["name"] for row in host_wire.ok("owner.list")["result"]["owners"]]
                    check("b" in names, "routing owner reuse: replacement is listed", names)
                    still_retired = b.call("resync")
                    check(still_retired.get("error", {}).get("code") == "owner_retired",
                          "routing owner reuse: old connection stays retired", still_retired)
                    b.ok("owner.select", {"name": "b"})
                    replacement = b.ok("resync")["result"]
                    check(replacement["host_incarnation"] != before_b["host_incarnation"],
                          "routing owner reuse: fresh owner incarnation", replacement)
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
                required = w.refused("resync", {}, "owner_required", "selection required")
                check(selection_details == {"name": "missing", "fix": "owner.list"} and
                      required.get("details") == {"owners": ["a", "b"], "fix": "owner.select"},
                      "routing refusal details: selection and owner_required preserve router details", [selection_details, required])
                w.ok("owner.select", {"name": "b"})
                w.ok("resync")
            finally:
                w.file.close()
                w.sock.close()
            # A detach needs no owner (T-12145 gap 5): a control connection
            # that never selected closes with `detached`, not owner_required,
            # and the server ends the connection.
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


def _routing_v3(run):
    """wire v3: two owners, one socket; each request names its owner, and a
    subscribe's stream stays with the owner it named."""
    binary = os.path.join(REPO, "target", "debug", "cardo-proof")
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
    binary = os.path.join(REPO, "target", "debug", "cardo-proof")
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


V2_CLASSES.append(routing)
RED_CLASSES.append("routing")
RED_CLAIMS["routing"] = "routing owner retirement:"
RED_LEGS["routing"] = [("routing", "routing owner retirement:"),
                       ("owner_inspect", "routing owner inspect:"),
                       ("unowned_detach", "routing detach: session.shutdown needs no owner")]
# Protocol 3 only: per-request owner addressing on the routed fixture.
V2_CLASSES.append(owners)
RED_CLASSES.append("owners")
RED_CLAIMS["owners"] = "each owner answers its own graph"


def held_ops(run):
    return [op for op in _discover(run)["operations"]
            if op.get("provider") != "cardo" and op.get("holds") is True]


@contextlib.contextmanager
def neutral_host(run, *flags):
    """A product grade's neutral host: the explicitly provisioned
    cardo-proof, attested by its own serving record against the binding and
    the graded host's Cardo revision before any row runs. The suite builds
    nothing and never falls back to a checkout binary. Answers a Run of the
    reference profile on it, attributed to the host label "neutral"."""
    binding = run.p.neutral_binding()
    check(isinstance(binding, dict) and {"binary", "cardo", "protocol"} <= set(binding),
          "the neutral binding names binary, cardo and protocol", binding)
    binary = binding["binary"]
    check(isinstance(binary, str) and os.path.isabs(binary) and os.access(binary, os.X_OK),
          "the neutral binding names an absolute executable cardo-proof", binding)
    graded = run.report.host_record("graded") or {}
    pin = graded.get("cardo")
    if pin is None and graded.get("socket"):
        pin = _serving_record(graded["socket"]).get("cardo")
        run.report.host("graded", cardo=pin)
    check(isinstance(pin, str) and pin, "the graded host reports its Cardo revision (kernel.status record)", graded)
    with tempfile.TemporaryDirectory(prefix="nh-", dir="/tmp") as work:
        reference = CardoProfile(work)
        upstream = os.path.join(work, "h.sock")
        host = reference.serve_host([binary, "serve", "--socket", upstream, *flags], os.path.join(work, "host.log"))
        try:
            record = _serving_record(upstream)
            attestation = {"cardo": record.get("cardo"), "protocol": record.get("protocol"), "state": record.get("state")}
            run.report.host("neutral", binary=binary, attestation=attestation, normal_release=False)
            check(record.get("state") == "serving", "the neutral host's record is serving", attestation)
            check(record.get("cardo") == binding["cardo"] == pin and record.get("protocol") == binding["protocol"],
                  "the neutral host reports the bound and graded Cardo revision and protocol",
                  {"record": attestation, "binding": binding, "graded": pin})
            with run.front(upstream) as path:
                wire = Wire(path)
                try:
                    yield Run(wire, reference, work, path, run.artifact_dir, run.break_mode,
                              report=run.report, host="neutral")
                finally:
                    wire.sock.close()
        finally:
            host.kill()


def _serving_record(path):
    """The host's own registry record, from kernel.status (cardo-app's App)."""
    wire = Wire(path)
    try:
        response = wire.call("kernel.status")
    finally:
        wire.sock.close()
    record = (response.get("result") or {}).get("record") if response.get("ok") else None
    check(isinstance(record, dict), "the host reports its serving record through kernel.status", response)
    return record


def held_answers(run):
    """§17's five assertions, reading pipelined answers in arrival order, on
    the profile's held lifecycle (cardo.wire-shared-profiles-v1)."""
    catalog = _discover(run)
    try:
        fixture, missing = run.p.held_fixture(run), None
    except Exception as error:  # a planning failure is a red H1, never an empty report
        fixture, missing = None, error
    reference = isinstance(fixture, ReferenceHeld) and fixture.attribution == "reference"
    own = "reference" if reference else "product"
    routed = "H5" if reference else "H5n"
    plan = Plan(run, "held_answers", [(row, {"attribution": own}) for row in ("H1", "H1b", "H2", "H3", "H4", "H4c")]
                + [(routed, {"attribution": own, "operation": "nvext.wait", "kind": "worker"} if reference else
                    {"attribution": "neutral", "operation": "nvext.wait", "kind": "worker", "host": "neutral"})])
    try:
        _held_answers(run, plan, catalog, fixture, missing, reference, routed)
    finally:
        plan.close()


def _held_answers(run, plan, catalog, fixture, missing, reference, routed):
    operations = _named(catalog["operations"])
    with plan.row("H1", "the discovered held set is exactly the fixture's") as seen:
        if missing is not None:
            raise missing
        _on_host(run, fixture)
        expected = frozenset(fixture.operations())
        named = ", ".join(sorted(expected))
        for op in catalog["operations"]:
            check(op.get("holds") is (op["name"] in expected),
                  f"held discovery: {named} holds and every other operation does not", op)
        for name in sorted(expected):
            check(any(op["name"] == name for op in catalog["operations"]),
                  f"held discovery: {name} is declared", catalog["operations"])
        held_op = fixture.operation()
        check(held_op in expected, "the held rows send one of the fixture's held operations",
              {"operation": held_op, "held": sorted(expected)})
        long = operations[held_op].get("long")
        kind = "long" if long is True else "worker" if long is False else None
        for row in ("H1", "H1b", "H2", "H3", "H4", "H4c"):
            plan.meta(row, operation=held_op, kind=kind)
        seen["held"] = sorted(expected)
    with plan.row("H1b", "the protocol's calls_outstanding declaration"):
        if V.v3:
            check(not any(e["code"] == "calls_outstanding" for e in catalog["errors"]),
                  "held discovery: protocol 3 has no calls_outstanding (no owner.select)", catalog["errors"])
        else:
            check(any(e["code"] == "calls_outstanding" for e in catalog["errors"]),
                  "held discovery: calls_outstanding is a base error", catalog["errors"])

    with contextlib.ExitStack() as stack:
        def connection(path):
            w = Wire(path)
            stack.callback(w.sock.close)
            stack.callback(w.file.close)
            return w

        def send(w, request_id, op, args=None, owner=None):
            line = {**ATTRIBUTION, "id": request_id, "op": op, "args": args or {}}
            if owner is not None:
                line["owner"] = owner
            w.file.write(json.dumps(line) + "\n")
            w.file.flush()

        def receive(w):
            return Wire.observe(json.loads(w.file.readline()))

        def hold_with(lifecycle, at, w, stem):
            args = lifecycle.prepare(at, w, stem)
            held = Held(lifecycle.operation(), args, time.monotonic())
            send(w, "h1", held.op, args)
            held.evidence = lifecycle.reached(at, held)
            return held

        def hold(w, stem):
            return hold_with(fixture, run, w, stem)

        # 2. This first read is deliberately raw: matching by id would hide order.
        with plan.row("H2", "the fast call answers before the held call"):
            w = connection(run.socket_path)
            w.ok("registry.discover")  # also teaches --mode held the declaration
            held = hold(w, "fast")
            send(w, "f1", "registry.discover")
            fast = receive(w)
            check(fast.get("id") == "f1", "the fast call answers before the held call", fast)
            fixture.release(run, held, not_before=held.sent + 2)
            answer = receive(w)
            elapsed = time.monotonic() - held.sent
            check(answer.get("id") == "h1" and answer.get("ok") is True and elapsed >= 2,
                  "the held call answers successfully by id no sooner than 2 s", [answer, elapsed])

        # 3. Non-held calls retain their order behind the outstanding call.
        with plan.row("H3", "undeclared operations answer in request order behind a held call"):
            doc = run.doc("held-query")
            held = hold(w, "ordered")
            for i in range(3):
                send(w, f"q{i}", V.op("document.query"), {V.G: doc["id"]})
            answers = [receive(w) for _ in range(3)]
            check([a.get("id") for a in answers] == ["q0", "q1", "q2"]
                  and all(a.get("ok") is True for a in answers),
                  "undeclared operations answer in request order behind a held call", answers)
            fixture.release(run, held)
            answer = receive(w)
            check(answer.get("id") == "h1", "the outstanding call retains its id")
            if not reference:
                check(answer.get("ok") is True, "the held call succeeds after release", answer)

        # 4. The real result.settled event proves cancellation of this call.
        with plan.row("H4", "hang-up settles the held call as cancelled") as seen:
            if reference:
                stream = Stream(run.socket_path)
                stack.callback(stream.close)
                cancelled = connection(run.socket_path)
                hold(cancelled, "cancel")
                closed = now_ms()
                cancelled.sock.shutdown(socket.SHUT_RDWR)
                cancelled.file.close()
                cancelled.sock.close()

                def cancellation():
                    return [(at, event) for at, event in stream.of("result.settled")
                            if at >= closed and event.get("detail", {}).get("Command", {})
                            .get("Refused", {}).get("failure", {}).get("code") == "cancelled"]
                settled = wait_for(cancellation, 1, "hang-up settles the outstanding command as cancelled")
                check(settled[0][0] - closed < 1000, "cancellation settles within 1 s of hang-up", settled)
                stream.wire.sock.shutdown(socket.SHUT_RDWR)
                fixture.restore(run)
            else:
                _held_cancellation(run, fixture, operations, connection, hold, receive, seen, explicit=False)

        with plan.row("H4c", "call.cancel on the held call's identity cancels it") as seen:
            long = operations[fixture.operation()].get("long")
            check(isinstance(long, bool), "discovery states whether the held operation is long",
                  operations[fixture.operation()])
            if long is False:
                raise _NotApplicable("the held operation declares long: false; call.list and call.cancel cover Long calls")
            _held_cancellation(run, fixture, operations, connection, hold, receive, seen, explicit=True)

        # 5. A real routed fixture proves both refusal and the subsequent selection.
        if reference:
            with plan.row("H5", "a held call on one owner holds no request naming another"):
                binary = os.path.join(REPO, "target", "debug", "cardo-proof")
                with tempfile.TemporaryDirectory(prefix="ch-", dir="/tmp") as work:
                    upstream = os.path.join(work, "h.sock")
                    host = run.p.serve_host([binary, "serve", "--socket", upstream, "--routed"],
                                            os.path.join(work, "host.log"))
                    try:
                        with run.front(upstream) as path:
                            _routed_held(stack, connection, send, receive, path, hold)
                    finally:
                        host.kill()
        else:
            with plan.row("H5n", "a held call on one owner holds no request naming another (neutral host)") as seen:
                with neutral_host(run, "--routed") as neutral:
                    seen["attestation"] = run.report.host_record("neutral").get("attestation")
                    lifecycle = ReferenceHeld(neutral.p)
                    _routed_held(stack, connection, send, receive, neutral.socket_path,
                                 lambda w, stem: hold_with(lifecycle, neutral, w, stem))


def _routed_held(stack, connection, send, receive, path, hold):
    routed = connection(path)
    if V.v3:
        # 5 on protocol 3: a held call on one owner does not
        # hold a request naming the other.
        probe = Wire(path, owner="b")
        stack.callback(probe.sock.close)
        incarnation_b = probe.ok("resync")["result"]["host_incarnation"]
        hold(routed, "owner")
        send(routed, "s1", "resync", owner="b")
        other = receive(routed)
        check(other.get("id") == "s1" and other.get("ok") is True
              and other["result"]["host_incarnation"] == incarnation_b,
              "a request naming owner b answers behind owner a's held call", other)
        check(receive(routed).get("id") == "h1", "owner a's held answer follows by id")
        return
    routed.ok("owner.select", {"name": "a"})
    hold(routed, "select")
    send(routed, "s1", "owner.select", {"name": "b"})
    refused = receive(routed)
    check(refused.get("id") == "s1" and refused.get("error", {}).get("code") == "calls_outstanding"
          and refused["error"]["details"] == {"outstanding": 1},
          "selection refuses calls_outstanding before changing the binding", refused)
    check(receive(routed).get("id") == "h1", "the old owner's held answer follows selection refusal")
    routed.ok("owner.select", {"name": "b"})


def _held_cancellation(run, fixture, operations, connection, hold, receive, seen, explicit):
    """A product held call's cancellation (H4 by hang-up, H4c by call.cancel):
    the settlement is correlated to this call by the identity call.list
    reported while it was held, then its effect, key and cleanup are
    observed, all before the fixture is restored. The window is a harness
    limit, not a native latency bound."""
    op = fixture.operation()
    if operations[op].get("long") is not True:
        raise MissingHook(fixture, "correlation",
                          "a non-Long held call has no supported client-visible correlation evidence")
    declared = idempotent_ops(run).get(op)
    case = None
    if declared:
        cases = run.p.keyed_cases(run)
        if op not in cases:
            raise MissingHook(run.p, "keyed_cases", f"no case for the keyed held operation {op}")
        case = cases[op]
    stream = None if explicit else Stream(run.socket_path)
    try:
        w = connection(run.socket_path)
        stem = "explicit" if explicit else "cancel"
        before = case.effects(run, stem) if case else None
        held = hold(w, stem)
        calls = run.wire.ok("call.list")["result"]["calls"]
        mine = [call for call in calls if call.get("op") == op]
        check(len(mine) == 1 and isinstance(mine[0].get("call"), str),
              "call.list names the one held call while it is held", calls)
        identity = seen["call"] = mine[0]["call"]
        if explicit:
            cancelled = run.wire.ok("call.cancel", {"call": identity})["result"]
            check(cancelled == {"call": identity, "cancelled": True},
                  "call.cancel on the held call's identity cancels it", cancelled)
            answer = receive(w)
            check(answer.get("id") == "h1" and answer.get("ok") is False,
                  "the held call answers its cancellation by id", answer)
            failure = answer["error"]
        else:
            w.sock.shutdown(socket.SHUT_RDWR)
            w.file.close()
            w.sock.close()

            def settled():
                return [event for _, event in stream.of("result.settled")
                        if ((event.get("detail", {}).get("Command", {}).get("Refused", {}).get("failure") or {})
                            .get("details") or {}).get("call") == identity]
            events = wait_for(settled, HARNESS_OBSERVE_S,
                              "harness observation: the hang-up settlement matching this call's call.list identity "
                              "is observed (a harness limit, not a native latency bound)")
            failure = events[0]["detail"]["Command"]["Refused"]["failure"]
        details = failure.get("details") or {}
        seen.update(code=failure.get("code"), effect=details.get("effect"))
        check(failure.get("code") == "call_cancelled", "a cancelled native Long settles call_cancelled", failure)
        check(details.get("call") == identity, "the cancellation names the held call's identity", failure)
        # A Rust Long can explicitly report effect none after cancellation.
        # Observe that authority; reaching the hold point alone does not
        # override it (calls.rs interruption_details).
        check(details.get("effect") in ("none", "unknown"),
              "a cancelled native Long reports its effect", failure)
        if case and details["effect"] == "unknown":
            key = _key_of(case, declared["field"], held.args)
            error = run.wire.refused(op, held.args, "idempotency_uncertain",
                                     "a same-key resend after an effect-unknown cancellation")
            check(_detail_payload(error) == {"operation": op, "key": key},
                  "the uncertain refusal names the operation and key", error)
            seen["key"] = "uncertain"
        observation = {}

        def ready():
            value = fixture.cleaned(run, held)
            check(isinstance(value, dict) and isinstance(value.get("ready"), bool)
                  and isinstance(value.get("observations"), dict),
                  "cleaned reports explicit readiness with its observations", value)
            observation.clear()
            observation.update(value)
            return value["ready"]
        wait_for(ready, HARNESS_OBSERVE_S, "harness observation: the cancelled call's cleanup is ready "
                 "(a harness limit, not a native latency or rollback bound)", lambda: observation)
        seen["cleanup"] = copy.deepcopy(observation)
        if case:
            _landed(run, case, stem, before, 0, "the cancelled call landed no effect")
    finally:
        if stream is not None:
            stream.close()
    fixture.restore(run)
    if case and details["effect"] == "none":
        # Cleanup and the original call's zero-effect check precede the
        # corrected same-key call, whose one effect proves actual release.
        _settles(run, case, op, declared["field"],
                 _key_of(case, declared["field"], held.args), failure, stem, seen)


V2_CLASSES.append(held_answers)
RED_CLASSES.append("held_answers")
RED_BREAKS["held_answers"] = "held"
RED_CLAIMS["held_answers"] = "the fast call answers before the held call"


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


V2_CLASSES.append(batch)
RED_CLASSES.append("batch")
RED_LEGS["batch"] = [("batch_partial", "no call of a refused batch lands"),
                     ("batch_blind", ("a later call sees what an earlier one left",
                                      "the committed node carries the later call's patch"))]


def prove_red(args, profile, workdir):
    """Each RED_CLASSES class behind its break must go red on a class
    assertion. A crash is not red, and a proxy that never serves is a harness
    failure, never evidence."""
    # ingest is a profile extra (the reference host's own provider), red-proven
    # where the profile runs it.
    classes = RED_CLASSES + [name for name in getattr(profile, "EXTRA", []) if name == "ingest"]
    selected = [name for name in classes if not args.only or name in args.only]
    if profile.name != "cardo":
        selected = [name for name in selected if name not in ("routing", "owners")]
    if not V.v3:
        selected = [name for name in selected if name not in ("owners", "batch")]
    wire = Wire(args.socket)
    try:
        if not graph_available(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in GRAPH_CLASSES]
        if not held_ops(Run(wire, profile, workdir)):
            selected = [name for name in selected if name != "held_answers"]
        readonly_batch = not client_write_ops(Run(wire, profile, workdir)) and not generic_types(Run(wire, profile, workdir))
        if not generic_types(Run(wire, profile, workdir)):  # N/A here, so nothing to prove red
            selected = [name for name in selected if name not in GENERIC_CLASSES]
        if profile.WIRE == 2 and not refusal_details_supported(Run(wire, profile, workdir)):
            selected = [name for name in selected if name != "refusal_detail"]
        if profile.WIRE == 2 and not client_write_ops(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in CLIENT_WRITE_CLASSES]
        if profile.WIRE == 2 and not attachable_types(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in ATTACH_CLASSES]
        if not profile.host_binary:
            selected = [name for name in selected if name not in RESTART_CLASSES]
        if not (profile.host_binary and profile.serves_ledger):
            selected = [name for name in selected if name not in DURABLE_CLASSES]
        if not profile.redproof_host:
            selected = [name for name in selected if name not in REDPROOF_HOST_CLASSES]
        if profile.WIRE == 2 and not idempotent_ops(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in IDEMPOTENCY_CLASSES]
        # A class the profile declares unavailable grades N/A, so it has
        # nothing to prove red either.
        selected = [name for name in selected if not profile.unavailable(name)]
    finally:
        wire.sock.close()
    # Each (class, break, claim): one per break, several for a class with legs.
    proofs = []
    for name in selected:
        legs = RED_LEGS.get(name) or [(RED_BREAKS.get(name, name), RED_CLAIMS.get(name, ""))]
        if name == "batch" and readonly_batch:
            legs = [("batch_readonly", "an ingest-only batch refusal: details.violations")]
        if V.v3:  # protocol 3 removed the owner-dialect inspect (wire v3)
            legs = [leg for leg in legs if leg[0] != "owner_inspect"]
        proofs.extend((name, mode, claim, len(legs) > 1) for mode, claim in legs)

    def prove(slot, proof):
        """One proof on one host; answers True red, False not red, None harness."""
        socket_path, slot_profile, slot_workdir = slot
        name, mode, claim, several = proof
        # Beside the host socket: short, under the AF_UNIX path limit.
        listen = os.path.join(os.path.dirname(os.path.realpath(socket_path)), f"red-{name}.sock")
        proxy = break_proxy(listen, socket_path, mode, slot_profile.write_op)
        if proxy is None:
            print(f"HARNESS {args.target} {name}: break_proxy --mode {mode} did not serve", flush=True)
            return None
        try:
            wire = Wire(listen)
            try:
                # A class that serves its own host puts the break in front of
                # that host instead (Run.front).
                globals()[name](Run(wire, slot_profile, slot_workdir, listen, args.artifact_dir, break_mode=mode))
                failure, went_red = None, False
            except Red as red:
                failure = str(red)
                claims = (claim,) if isinstance(claim, str) else claim
                went_red = any(expected in failure for expected in claims)
            except Exception:  # a crash under the break is not the class going red
                failure, went_red = traceback.format_exc(limit=3).strip(), False
            finally:
                wire.sock.close()
        finally:
            proxy.kill()
            proxy.wait()
            if os.path.exists(listen):
                os.unlink(listen)
        if went_red:
            print(f"RED   {args.target} {name} under break --mode {mode} (as required)", flush=True)
        else:
            print(f"NOT RED {args.target} {name} under --mode {mode}: {failure or 'the class held'}", flush=True)
        os.makedirs(args.log_dir, exist_ok=True)
        log = f"{name}.{mode}.red.log" if several else f"{name}.red.log"
        with open(os.path.join(args.log_dir, log), "w") as handle:
            handle.write(json.dumps({
                "class": name, "break_mode": mode, "went_red": went_red, "claim": claim,
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "failure": failure,
            }, indent=2) + "\n")
        return went_red

    outcomes = harness.run_jobs(scheduled(proofs, lambda proof: proof[0]), slots(args, profile, workdir), prove)
    if None in outcomes:
        return 1
    failures = outcomes.count(False)
    print(f"{args.target}: {len(proofs) - failures}/{len(proofs)} went red under their break")
    return 1 if failures else 0


# The classes that take longest, longest first. A scheduling hint only: the
# jobs on several hosts start with these so none of them starts last.
LONGEST = ["subscriptions", "bootstrapping", "ingest", "rebuild_live", "held_answers", "query",
           "idempotency", "routing", "replay", "ingest_ledger", "durable"]


def scheduled(jobs, name_of):
    """jobs, the LONGEST classes first, otherwise in their listed order."""
    rank = {name: index for index, name in enumerate(LONGEST)}
    return sorted(jobs, key=lambda job: rank.get(name_of(job), len(LONGEST)))


def slots(args, profile, workdir):
    """One (socket, profile, workdir) per --socket: each served host's
    classes run one at a time on their own profile and workdir. The first
    host keeps the suite's workdir and profile."""
    if len(args.sockets) == 1:
        return [(args.sockets[0], profile, workdir)]
    answer = []
    for index, path in enumerate(args.sockets):
        directory = os.path.join(workdir, f"h{index}")
        os.makedirs(directory, exist_ok=True)
        answer.append((path, type(profile)(directory), directory))
    return answer


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", choices=["cardo", "cardo-ui", "arris", "foundry", "aspd", "praesidium"], required=True)
    parser.add_argument("--fixture", help="foundry: the kernel's FOUNDRY_WRKP_FIXTURE file")
    parser.add_argument("--socket", dest="sockets", action="append", default=[],
                        help="the host's socket (praesidium defaults to the installed local kernel); repeat it "
                             "to grade across several hosts of one build and flags, each socket in its own "
                             "directory: each host runs its share of the classes one at a time")
    parser.add_argument("--aspd-release", help="aspd: the ASP release whose raspd the suite serves "
                                               "(default: the system aspd namespace's selected release)")
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--artifact-dir", default=os.path.join(REPO, "var", "ingest-e2e"),
                        help="where the ingest class writes its <timestamp>.json")
    parser.add_argument("--class", dest="only", action="append", help="run only this class or cell (repeatable)")
    parser.add_argument("--prove-red", action="store_true", help="run each RED_CLASSES class under its break; expect red")
    parser.add_argument("--log-dir", default=os.path.join(REPO, "var", "wire-red"),
                        help="with --prove-red: where <class>.red.log goes")
    parser.add_argument("--protocol", type=int, choices=[2, 3], default=2,
                        help="the wire protocol to grade (praesidium always detects it through discovery)")
    args = parser.parse_args()
    args.socket = args.sockets[0] if args.sockets else None
    if len({os.path.dirname(os.path.realpath(path)) for path in args.sockets}) < len(args.sockets):
        parser.error("each --socket needs its own directory (the red leg's break proxies listen beside it)")
    if args.protocol == 3 and args.target not in ("cardo", "cardo-ui", "praesidium"):
        parser.error(f"--protocol 3 is supported by cardo, cardo-ui and praesidium; {args.target} speaks protocol 2")
    os.makedirs(args.workdir, exist_ok=True)
    workdir = os.path.realpath(args.workdir)
    if args.target == "praesidium":
        if args.prove_red:
            parser.error("the live read-only suite has no scratch mutation/break fixture")
        return praesidium_live.grade(args)
    V.set(args.protocol)
    if args.target == "foundry":
        if not args.fixture:
            parser.error("--target foundry needs --fixture (the kernel's FOUNDRY_WRKP_FIXTURE)")
        profile = FoundryProfile(workdir, os.path.realpath(args.fixture))
    elif args.target == "aspd":
        release = args.aspd_release or AspdProfile.installed_release()
        profile = AspdProfile(workdir, os.path.realpath(release) if release else None)
        if not profile.host_binary or not os.path.exists(profile.host_binary):
            print(f"SKIP  aspd: no raspd in the release {release}")
            return 0
        args.socket = profile.start()
        args.sockets = [args.socket]
        try:
            return (prove_red if args.prove_red else grade)(args, profile, workdir)
        finally:
            profile.stop()
    else:
        profile = {"cardo": CardoProfile, "cardo-ui": UiProfile, "arris": ArrisProfile}[args.target](workdir)
    if not args.socket:
        parser.error(f"--target {args.target} needs --socket")
    if args.prove_red:
        return prove_red(args, profile, workdir)
    return grade(args, profile, workdir)


def _not_applicable(args, name, profile, has_graph, writes, generic, attachable, refusal_details, idempotent, held):
    """The legacy N/A line for a class this target cannot grade, or None."""
    if name in GRAPH_CLASSES and not has_graph:
        return f"N/A   {args.target} {name}: discovery declares no graph, node type or ingest operation"
    if name == "held_answers" and not held:
        return f"N/A {args.target} held_answers: no operation declares holds"
    if name in CLIENT_WRITE_CLASSES and not writes:
        return f"N/A   {args.target} {name}: no client write op declared"
    if name == "refusal_detail" and not refusal_details:
        return f"N/A   {args.target} {name}: no schema_refused/edit_refused vocabulary declared"
    if name in GENERIC_CLASSES and not generic:
        return f"N/A   {args.target} {name}: no edits: generic node type declared"
    if name in ATTACH_CLASSES and not attachable:
        return f"N/A   {args.target} {name}: no attachable node type declared"
    if name in IDEMPOTENCY_CLASSES and not idempotent:
        return f"N/A   {args.target} {name}: no operation declares idempotency"
    if name in DURABLE_CLASSES and not (profile.host_binary and profile.serves_ledger):
        return f"N/A   {args.target} {name}: the suite serves no ledger source for this target"
    if name == "routing" and profile.name != "cardo":
        return f"N/A   {args.target} {name}: no two-owner routing fixture"
    if name == "batch" and not V.v3:
        return f"N/A   {args.target} {name}: graph.batch is protocol 3's"
    if name == "owners" and not (V.v3 and profile.name == "cardo"):
        return f"N/A   {args.target} {name}: " + ("no two-owner routing fixture" if V.v3 else
               "protocol 2 selects an owner per connection; per-request owners are protocol 3")
    if name in RESTART_CLASSES and not profile.host_binary:
        return f"N/A   {args.target} {name}: the suite starts no host for this target"
    if profile.unavailable(name):
        return f"N/A   {args.target} {name}: {profile.unavailable(name)}"
    return None


def _contract(catalog):
    """The held and keyed declarations a labelled host must share with
    normal discovery (descriptions and examples aside)."""
    return {op["name"]: {key: value for key, value in op.items() if key not in ("description", "examples")}
            for op in catalog["operations"]
            if op.get("provider") != "cardo" and (op.get("holds") is not False or op.get("idempotency"))}


def grade(args, profile, workdir, report=None):
    """Grades the target; answers the exit status. A caller-owned Report
    receives the structured grade, and then incomplete required coverage is
    nonzero too; without one, a focused --class run keeps its meaning."""
    explicit = report is not None
    report = report if explicit else Report()
    report.target = args.target
    report.host("graded", socket=args.socket, normal_release=True)
    Wire.observed_refusals.clear()
    Wire.refusal_examples.clear()
    classes = CLASSES + (V2_CLASSES if profile.WIRE == 2 else [])
    checks = [(f.__name__, f) for f in classes] + [(name, globals()[name]) for name in profile.EXTRA + profile.CELLS]
    if V.v3:
        checks.append(("refusal_shape", refusal_shape))
    # Discovery grades last, including profile extras and cells.
    checks = [row for row in checks if row[0] != "discovery"] + [("discovery", discovery)]
    try:
        return _grade(args, profile, workdir, report, explicit, checks)
    except Exception as error:
        # Setup or discovery outside any class: a red entry before the nonzero
        # exit. Without a caller's Report the exception escapes, as before.
        failure = str(error) if isinstance(error, Red) else traceback.format_exc(limit=3).strip()
        report.fail("grade", failure)
        if not explicit:
            raise
        print(f"RED   {args.target} grade: {failure}")
        return 1


def _grade(args, profile, workdir, report, explicit, checks):
    for path in args.sockets[1:]:
        wire = Wire(path)
        try:
            profile.setup(wire)
        finally:
            wire.sock.close()
    labelled = profile.hosts()
    for label, assignment in labelled.items():
        report.host(label, socket=assignment.socket, normal_release=False)
        wire = Wire(assignment.socket)
        try:
            profile.setup(wire)
        finally:
            wire.sock.close()
    wire = Wire(args.socket)
    try:
        has_graph = graph_available(Run(wire, profile, workdir))
        profile.setup(wire)
        # Derived from discovery, never declared by a profile (wire v2 §0).
        writes = client_write_ops(Run(wire, profile, workdir)) if profile.WIRE == 2 else [profile.write_op]
        generic = generic_types(Run(wire, profile, workdir)) if profile.WIRE == 2 else []
        attachable = attachable_types(Run(wire, profile, workdir)) if profile.WIRE == 2 else []
        refusal_details = refusal_details_supported(Run(wire, profile, workdir)) if profile.WIRE == 2 else False
        idempotent = idempotent_ops(Run(wire, profile, workdir)) if profile.WIRE == 2 else {}
        held = held_ops(Run(wire, profile, workdir)) if profile.WIRE == 2 else []
        normal = _contract(_discover(Run(wire, profile, workdir))) if profile.CLASS_HOSTS else {}
    finally:
        wire.sock.close()
    red = na = 0
    runnable = []
    for name, run_check in checks:
        line = _not_applicable(args, name, profile, has_graph, writes, generic, attachable, refusal_details,
                               idempotent, held)
        if line is None:
            report.require(name)
        if args.only and name not in args.only:
            continue
        if line:
            na += 1
            print(line)
            report.outcome(name, "n/a", "graded", line)
            continue
        runnable.append((name, run_check))

    def assignment(name):
        """The labelled host a class is assigned to, or a reason it cannot run there."""
        label = profile.CLASS_HOSTS.get(name)
        if label is None:
            return "graded", None
        if label not in labelled:
            return label, f"no host assigned for label {label!r}"
        try:
            wire = Wire(labelled[label].socket)
            try:
                there = _contract(_discover(Run(wire, profile, workdir, host=label)))
            finally:
                wire.sock.close()
        except Exception as error:
            return label, f"the labelled host {label!r} could not be discovered: {error}"
        different = sorted(op for op in normal if there.get(op) != normal[op])
        if different:
            return label, (f"the labelled host {label!r} declares {different} differently from normal discovery: "
                           f"{json.dumps({op: [normal[op], there.get(op)] for op in different}, default=str)[:900]}")
        return label, None

    def run_one(slot, row):
        """One class on one host; answers True when it went red."""
        (socket_path, slot_profile, slot_workdir, label), (name, run_check) = slot, row
        suffix = "" if label == "graded" else f" [host {label}]"
        wire = Wire(socket_path)
        try:
            run_check(Run(wire, slot_profile, slot_workdir, socket_path, args.artifact_dir, report=report, host=label))
            print(f"GREEN {args.target} {name}{suffix}")
            report.outcome(name, "green", label)
            return False
        except Red as failure:
            print(f"RED   {args.target} {name}{suffix}: {failure}")
            report.outcome(name, "red", label, str(failure))
        except Exception:  # a crash in the suite or a malformed answer is red too
            failure = traceback.format_exc(limit=3).strip()
            print(f"RED   {args.target} {name}{suffix}: {failure}")
            report.outcome(name, "red", label, failure)
        finally:
            wire.sock.close()
        return True

    # Discovery grades last, once every other class has run on every host:
    # it checks each refusal any of them observed is declared.
    last = [row for row in runnable if row[0] in ("discovery", "refusal_shape")]
    graded, assigned = [], {}
    for row in runnable:
        if row in last:
            continue
        label, refusal = assignment(row[0])
        if refusal is not None:
            red += 1
            print(f"RED   {args.target} {row[0]} [host {label}]: {refusal}")
            report.outcome(row[0], "red", label, refusal)
            report.record({"class": row[0], "row": "assignment", "attribution": "product", "operation": None,
                           "kind": None, "host": label, "status": "red", "claim": "the class's labelled host",
                           "failure": refusal, "observed": {}})
        elif label == "graded":
            graded.append(row)
        else:
            assigned.setdefault(label, []).append(row)
    graded_slots = [(path, slot_profile, slot_workdir, "graded")
                    for path, slot_profile, slot_workdir in slots(args, profile, workdir)]
    red += sum(harness.run_jobs(scheduled(graded, lambda row: row[0]), graded_slots, run_one))
    for label, rows in assigned.items():
        red += sum(harness.run_jobs(scheduled(rows, lambda row: row[0]),
                                    [(labelled[label].socket, profile, workdir, label)], run_one))
    red += sum(harness.run_jobs(last, [(args.socket, profile, workdir, "graded")], run_one))
    ran = sum(1 for name, _ in checks if not args.only or name in args.only) - na
    print(f"{args.target}: {ran - red}/{ran} green" + (f", {na} n/a" if na else ""))
    if not explicit:
        return 1 if red else 0
    verdict = report.as_dict()
    print(f"REPORT {args.target}: complete={verdict['complete']} aggregate_pass={verdict['aggregate_pass']} "
          f"normal_release_pass={verdict['normal_release_pass']}")
    return 1 if red or not verdict["complete"] else 0


if __name__ == "__main__":
    sys.exit(main())
