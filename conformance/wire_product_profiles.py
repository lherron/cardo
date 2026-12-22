import contextlib
import os
import shutil
import tempfile

from harness import check
from wire_fixture import Run, _write
from wire_profiles import CardoProfile
from wire_transport import V, Wire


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


class GenerationFixture:
    """The generation fixture for a product host with no reference provider of
    its own to toggle: the suite enables a one-type provider, `wiresuite-gen`,
    and the registry classes switch it off and on. Mix it in ahead of
    CardoProfile (`class MyProfile(GenerationFixture, CardoProfile)`); it also
    sets the generic edit kinds and no idempotent operation. It replaces what
    a product profile once inherited from FoundryProfile, retired at 7f18ad8.
    """

    idempotent_op = None
    edit_kinds = ["upsert", "remove_by_key"]
    GENERATION_FIXTURE = {"provider": "wiresuite-gen", "version": "1", "node_types": [{
        "name": "wiresuite.gen", "schema_version": 1, "root": True,
        "payload": {"kind": "object", "fields": {"label": {"kind": "string"}}}}]}
    GEN = GENERATION_FIXTURE

    def setup(self, wire):
        wire.call("registry.disable", {"provider": "wiresuite-gen"})
        wire.ok("registry.enable", self.GEN)

    def provider_declared(self, wire):
        return any(t["name"] == "wiresuite.gen" for t in wire.ok(self.discover_op)["result"]["node_types"])

    def provider_off(self, wire):
        return wire.ok("registry.disable", {"provider": "wiresuite-gen"})["result"]["generation"]

    def provider_on(self, wire):
        return wire.ok("registry.enable", self.GEN)["result"]["generation"]


class ServedProductProfile(ServedLifecycle, GenerationFixture, CardoProfile):
    """An ingest-only product served on a private root over a fake upstream."""

    serves_ledger = False
    redproof_host = False
    BINDING = "wiresuite"
    CELLS = []
    EXTRA = []

    def __init__(self, workdir):
        super().__init__(workdir)
        self.attached = None

    def pipeline(self, run, doc, head, commits):
        refused = []
        for _ in range(commits):
            response = self.write(run, doc, [self.put_edit("o", self.query_types["ledger"], {"name": "o"})])
            if not response.get("ok"):
                refused.append(response)
        return refused

    def setup(self, wire):
        sources = wire.ok(self.discover_op)["result"].get("sources", [])
        # host_binary is None on a target the suite cannot start (above).
        host = os.path.basename(self.host_binary) if self.host_binary else type(self).__name__
        check(not any(source.get("durability") == "ledger" for source in sources),
              f"{host} declares no ledger source "
              "(else the durable classes are gradable: revisit serves_ledger)",
              sources)
        GenerationFixture.setup(self, wire)

    def binding(self, wire):
        bindings = wire.ok("ingest.status", {V.G: self.attached})["result"]["bindings"]
        return next((b for b in bindings if b["binding"] == self.BINDING), None)


class UiProfile(CardoProfile):
    """cardo-ui (`docs/cardo-wire-v3.md` §31): the cardo wire with the `ui` domain. Scratch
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
        """A workspace without a main slot (`docs/cardo-wire-v3.md` §31)."""
        edits = [self.create_edit("pl-w", "window", {"title": "pl"}),
                 dict(self.create_edit("pl-ws", "workspace", {"name": "pl", "archived": False}),
                      parent="pl-w", order="a")]
        return edits, "pl-ws", "pane_law/one_main"

    PROVIDER = "ui"
    serves_ledger = False
    redproof_host = False

    host_binary = "cardo-ui"

    def serve_argv(self, binary, socket_path, state):
        return [binary, "--socket", socket_path]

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
        """The `ui` provider's declarations, rebuilt from the discovery projection
        (`docs/cardo-wire-v3.md` §4), so re-enabling restores what was disabled."""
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
        pin = serving_record(graded["socket"]).get("cardo")
        run.report.host("graded", cardo=pin)
    check(isinstance(pin, str) and pin, "the graded host reports its Cardo revision (kernel.status record)", graded)
    with tempfile.TemporaryDirectory(prefix="nh-", dir="/tmp") as work:
        reference = CardoProfile(work)
        upstream = os.path.join(work, "h.sock")
        host = reference.serve_host([binary, "serve", "--socket", upstream, *flags], os.path.join(work, "host.log"))
        try:
            record = serving_record(upstream)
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


def serving_record(path):
    """The host's own registry record, from kernel.status (cardo-app's App).
    Product profiles use it to report the cardo revision a host serves."""
    wire = Wire(path)
    try:
        response = wire.call("kernel.status")
    finally:
        wire.sock.close()
    record = (response.get("result") or {}).get("record") if response.get("ok") else None
    check(isinstance(record, dict), "the host reports its serving record through kernel.status", response)
    return record


# The name product profiles imported before it was public (lattice-v1.26 to v1.40).
_serving_record = serving_record
