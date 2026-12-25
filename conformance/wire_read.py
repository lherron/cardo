import json
import time

from harness import check
from harness import wait_for
from wire_discovery import _discover, _named, client_write_ops
from wire_fixture import _at, _history, _write
from wire_transport import ATTRIBUTION, Stream, V, Wire, _detail_payload, _violations


# --- socket classes (docs/cardo-wire-v3.md) ----------


ROW_KEYS = {"id", "type", "revision", "payload", "domain", "links"}


def _nested(path, value):
    """{"a": {"b": value}} for the dotted path "a.b"."""
    for part in reversed(path.split(".")):
        value = {part: value}
    return value


def _ids(run, rows):
    """The suite's node ids of `rows`, in row order, without a target's own
    bookkeeping rows (an ingest cursor)."""
    return [run.p.logical(row) for row in rows if run.p.logical(row) is not None]


def _by_id(run, rows, expected, claim):
    """`rows` are exactly the `expected` suite nodes, ordered by row id."""
    ids = [row["id"] for row in rows if run.p.logical(row) is not None]
    check(ids == sorted(ids) and sorted(_ids(run, rows)) == sorted(expected) and len(ids) == len(expected),
          claim, {"rows": [[row["id"], run.p.logical(row)] for row in rows], "expected": expected})


def history_refusal(run, doc):
    """The graph policy the host advertised or the profile actually opened."""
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
    # client write op; a kernel without one (`docs/cardo-wire-v3.md` §0) has no write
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


# --- replay, `docs/cardo-wire-v3.md` §11 -----------------------------------------------------------


def _receipts(stream, count, claim):
    return [event for _, event in wait_for(lambda: len(stream.of("receipt")) >= count and stream.of("receipt"),
                                           5, claim, lambda: stream.events[-3:])]


def _resume(path, doc, after):
    stream = Stream(path, {"after": after, V.GS: [doc["id"]], "kinds": ["receipt"]})
    check(stream.response.get("ok") is True and isinstance(stream.response["result"].get("replayed"), int),
          f"events.subscribe {{after: {after}}} on the ring replies {{cursor, replayed}}", stream.response)
    return stream, stream.response["result"]


def _resync_without_nodes(run):
    """`resync {nodes: false}` is the whole reply less each graph's nodes."""
    declared = run.wire.ok(run.p.discover_op, {"operation": "resync"})["result"]["operation"]["input"]["fields"]
    check(declared.get("nodes", {}).get("kind") == "boolean", "discovery declares resync's nodes argument", declared)
    # Another commit may land between two reads: compare a pair at one cursor.
    for _ in range(50):
        whole = run.wire.ok("resync", {"nodes": True})["result"]
        heads = run.wire.ok("resync", {"nodes": False})["result"]
        if whole["cursor"] == heads["cursor"]:
            break
    check(any(graph.get("nodes") for graph in whole[V.GS].values()), "the whole resync has nodes", sorted(whole[V.GS]))
    expected = dict(whole, **{V.GS: {name: {key: value for key, value in graph.items() if key != "nodes"}
                                     for name, graph in whole[V.GS].items()}})
    check(heads == expected, "resync {nodes: false} is the whole reply without each graph's nodes",
          {"heads": heads, "whole": {name: sorted(graph) for name, graph in whole[V.GS].items()}})
    for args in ({"nodes": 1}, {"nodes": None}, {"node": False}, {"nodes": False, "graph": "g"}):
        run.wire.refused("resync", args, "invalid_argument", f"resync {args}")


def replay(run):
    """`docs/cardo-wire-v3.md` §11: events.subscribe {after} replays from the bounded ring."""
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
    whole = run.wire.ok("resync")["result"]
    newest = whole["cursor"]
    current, result = _resume(path, doc, newest)
    check(result["replayed"] == 0, "a resume at the newest cursor replays nothing", result)
    run.commit(doc, "r5")
    arrived = _receipts(current, 1, "a resume at newest still delivers the next live receipt")
    check(arrived[0]["cursor"] > newest, "the delivered receipt is new", arrived)
    current.close()
    _resync_without_nodes(run)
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
    # 6. A successful read settles with its status and no result; a write keeps its value.
    doc["revision"] = run.state(doc)[1]
    _settlement_values(run, doc)


def _settlement_values(run, doc):
    """wire v3 §11: a successful read's result.settled omits value; a write's carries it."""
    settled = Stream(run.socket_path, {V.GS: [doc["id"]], "kinds": ["result.settled"]})
    try:
        def success(nth, claim):
            event = wait_for(lambda: len(settled.of("result.settled")) >= nth and settled.of("result.settled")[nth - 1][1],
                             10, claim, lambda: settled.events[-3:])
            outcome = (event.get("detail") or {}).get("Command") or {}
            member = outcome.get("Succeeded", outcome.get("Read"))
            check(isinstance(member, dict), f"{claim} as a success", event)
            return member, event
        run.commit(doc, "settled-write")
        member, event = success(1, "the write settles")
        check("value" in member, "a successful write's settlement carries its value", event)
        read = run.wire.ok("ingest.status", {V.G: doc["id"]})
        check("bindings" in read["result"], "the read's reply carries its result", read)
        member, event = success(2, "ingest.status, a read, settles")
        check("value" not in member, "a successful read's settlement carries no value", event)
    finally:
        settled.close()


# --- restart, `docs/cardo-wire-v3.md` §12 ------------------------------------------------
