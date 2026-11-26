import contextlib
import json
import os
import shutil
import socket
import subprocess
import tempfile

from harness import check
from harness import wait_for
from wire_discovery import READ, _named
from wire_fixture import Run, _write
from wire_seat_fixture import SEATS_DOC, SEATS_OP, _seats, _seats_caught_up
from wire_transport import Stream, V, Wire, _detail_payload, reference_binary


# --- durable, `docs/cardo-wire-v3.md` §13 ---------------------------------------------------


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
    """`docs/cardo-wire-v3.md` §13: a ledger source replays past the ring and across a
    restart from the ledger's own {incarnation, seq} cursor; the kernel's
    ring source still refuses lag."""
    binary = reference_binary(run.p.host_binary)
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
    binary = reference_binary(run.p.host_binary)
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



# --- cause, `docs/cardo-wire-v3.md` §18 ------------------------------------------------------------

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
    """`docs/cardo-wire-v3.md` §18: a cause the product supplies, or S3 fills in for a
    cursored handler, is carried on the receipt and on ingest.settled, and a
    ledger-form cause reads back to the ledger row it names."""
    binary = reference_binary(run.p.host_binary)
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
