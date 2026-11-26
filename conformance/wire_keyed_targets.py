import json
import os
import shutil
import sqlite3
import tempfile
import time

from harness import check
from harness import wait_for
from wire_fixture import _evidence
from wire_seat_fixture import SEATS_DOC, SeatHost, _seat_model
from wire_transport import Stream, V, now_ms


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
