import contextlib
import copy
import json
import os
import threading
import time
import uuid

from harness import wait_for
from wire_discovery import _discover, _discovery_probe, built_ins
from wire_fixture import Host
from wire_graph import _nodes, _verb, generic_types
from wire_report import Held, HeldFixture, KeyedCase, MissingHook
from wire_transport import ATTRIBUTION, V, Wire, _held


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
        return {"kind": V.WHOLE,
                V.G: doc["id"], "session": doc["session"], "revision": doc["revision"]}

    def write_at_read_fence(self, run, doc, fence, edits):
        return run.wire.call(self.write_op, dict(edits=edits, target={"fence": fence}))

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
    # The restart class (`docs/cardo-wire-v3.md` §12) starts and restarts its own host from
    # target/debug/<host_binary>; a target the suite cannot start grades N/A.
    host_binary = None
    # The durable class (`docs/cardo-wire-v3.md` §13) serves its host with `--ledger PATH`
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
        "protocol": {"major", "minor"}} for a product's neutral rows.

        The binary must be an installed cardo-proof, not a bare `cargo build`
        output: it reads <prefix>/lib/cardo-proof/runtime.json beside its
        <prefix>/bin/, which `cardo-proof install-python
        <prefix>/lib/cardo-proof <python>` writes (`just install-proof
        <prefix>` in the cardo checkout does both)."""
        raise MissingHook(self, "neutral_binding", "neutral rows need an explicitly provisioned cardo-proof")


class CardoProfile(Profile):
    name = "cardo"
    # Existing product profiles inherit this legacy grade capability marker.
    WIRE = 2
    format = "nonvisual"
    # A read operation the target declares beside the write op (`docs/cardo-wire-v3.md` §4).
    read_op = "nonvisual.inspect"
    # Every edit kind the write op accepts.
    edit_kinds = ["nonvisual.put", "nonvisual.remove", "nonvisual.create", "upsert", "remove_by_key"]
    stale_codes = ["stale_revision", "stale_session", "stale_read"]
    # The event ring bound cardo-proof is composed with (`docs/cardo-wire-v3.md` §11), per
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

    # idempotency (`docs/cardo-wire-v3.md` §16): the keyed worker op, its served declaration,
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

    # node_verbs (`docs/cardo-wire-v3.md` §14): a generic type, the dotted payload paths a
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

    # resources (`docs/cardo-wire-v3.md` §29): cardo-proof's attachable probe type, whose node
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
