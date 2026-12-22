import copy
import json
import os
import socket
import threading
import time
import traceback

from harness import Red
from harness import check
from harness import wait_for
from wire_fixture import _evidence
from wire_transport import ATTRIBUTION, Stream, V, Wire, now_ms


# --- ingest class (cardo-proof, ingest v1 §12) -----------------------------------------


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
        # Send fifty wakes as a concurrent burst across ten connections (five
        # pipelined wakes each, well within command_capacity). One connection
        # serializes fifty connection-to-owner scheduling handoffs, which on a
        # contended host can outlast a 2 s run and test a sustained stream
        # instead of wake coalescing.
        wires = [Wire(ing.run.socket_path) for _ in range(10)]
        batches = [[{"id": f"burst-{c}-{i}", "op": "ingest.wake",
                     "args": {V.G: doc, "binding": "burst"}} for i in range(5)]
                   for c in range(len(wires))]
        try:
            for wire, batch in zip(wires, batches):
                wire.file.writelines(json.dumps(request) + "\n" for request in batch)
                wire.file.flush()
            for wire, batch in zip(wires, batches):
                for request in batch:
                    response = Wire.observe(json.loads(wire.file.readline()))
                    check(response.get("id") == request["id"] and response.get("ok") is True,
                          "every pipelined burst wake succeeds in order", response)
        finally:
            for wire in wires:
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
    # Wait for the watcher's startup wake to settle before sampling appends, so
    # it cannot trigger an extra unchanged run right after the first sample commits.
    wait_for(lambda: ing.status(doc, "s")["runs"]["settled"] >= 2, 5,
             "source startup wake settles", lambda: ing.status(doc, "s"))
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
