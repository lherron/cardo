import json
import os
import sqlite3
import subprocess
import time

from harness import check
from harness import wait_for
from wire_fixture import HOST_BREAKS
from wire_transport import V, Wire, reference_binary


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


# --- rebuild_live (F2) and bootstrapping (B6), projections v1 §8 ----------------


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
        self.binary = reference_binary(name)
        if not os.path.exists(self.binary):
            raise RuntimeError(f"no {self.binary}: build it before this class")
        self.host = self.wire = None

    def seats(self, *args):
        return _seats(reference_binary(self.run.p.host_binary), self.ledger, *args)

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
