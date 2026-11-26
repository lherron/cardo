import json
import os
import shutil
import tempfile
import threading
import time

from harness import check
from harness import wait_for
from wire_fixture import _evidence
from wire_seat_fixture import (
    SEATS_DOC,
    SEATS_OP,
    SeatHost,
    _minutes,
    _observations,
    _projected,
    _rebuilt,
    _seat_binding,
    _seat_model,
    _seats,
    _seats_caught_up,
)
from wire_transport import Stream, V, Wire, now_ms, reference_binary


# --- ingest_ledger, projections v1 §8 (the ingest class, extended) ---------------------


def ingest_ledger(run):
    """projections v1 §8, the ingest class extended to a Rust binding: an
    in-process LedgerIngest binding (B1, S5) projects cardo-proof's seat model,
    an S2 ledger plus state tables, end to end. Killed mid-catch-up and
    restarted, it resumes from the cursor its commits wrote into the document,
    not a reset, and every row's key is present after catch-up."""
    binary = reference_binary(run.p.host_binary)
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
            binary = reference_binary(run.p.host_binary)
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
