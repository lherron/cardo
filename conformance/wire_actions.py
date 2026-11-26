import contextlib
import copy
import json
import os
import socket
import tempfile
import time
import uuid

from harness import check
from harness import wait_for
from wire_discovery import _discover, _named
from wire_product_profiles import neutral_host
from wire_profiles import ReferenceHeld, ReferenceStamp
from wire_report import (
    CONTRACT_ROWS,
    HARNESS_OBSERVE_S,
    Held,
    MissingHook,
    Plan,
    REVIEWED_ROWS,
    _NotApplicable,
    _on_host,
)
from wire_transport import ATTRIBUTION, Stream, V, Wire, _detail_payload, now_ms, reference_binary


# --- idempotency, `docs/cardo-wire-v3.md` §16 ---------------------------------------------------


def idempotent_ops(run):
    """Non-built-in operations whose discovery entry declares idempotency."""
    return {op["name"]: op["idempotency"] for op in _discover(run)["operations"]
            if op.get("provider") != "cardo" and op.get("idempotency")}


def idempotency(run):
    """Grade `docs/cardo-wire-v3.md` §16 on every declared keyed operation, through the profile's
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


def held_ops(run):
    return [op for op in _discover(run)["operations"]
            if op.get("provider") != "cardo" and op.get("holds") is True]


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
        check(not any(e["code"] == "calls_outstanding" for e in catalog["errors"]),
              "held discovery: protocol 3 has no calls_outstanding (no owner.select)", catalog["errors"])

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
                binary = reference_binary("cardo-proof")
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
