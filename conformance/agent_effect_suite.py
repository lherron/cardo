#!/usr/bin/env python3
"""The cardo-agent effect-wire conformance suite: black-box, stdlib only.

It grades docs/cardo-agent-v1.md §3 against `cardo-proof serve --agent-socket`,
never an in-process API. It owns the served process: every class starts a
fresh host in its own directory and SIGKILLs and restarts it where the class
says so. Effects are counted from the host's durable state (the per-commit
`effects` document and the `scratch/` directory beside the socket).

    agent_effect_suite.py --binary PATH --workdir DIR [--class NAME]...
    agent_effect_suite.py --binary PATH --workdir DIR --prove-red --log-dir DIR

With --prove-red each class runs behind conformance/agent_break_proxy.py in
the mode that breaks it, must go red, and leaves <class>.red.log in --log-dir.
Exit status is 0 when every class holds (or, with --prove-red, when every
class went red under its break) and 1 otherwise.
"""

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback

from attribution import identify

ATTRIBUTION = identify("cardo-effect-suite", "cardo-effect-suite")

HERE = os.path.dirname(os.path.realpath(__file__))
WORKSPACE = "workspace:proof"
TARGET = {"kind": "workspace", "workspace_id": WORKSPACE}
KERNEL = {"name": "proof.kernel_write", "version": 1}
SERIAL = {"name": "proof.scratch_write", "version": 1}
CONCURRENT = {"name": "proof.scratch_write_concurrent", "version": 1}
RESIDENT = {
    "actor_id": "actor:a", "actor_instance_id": "actor-instance:a", "assignment_id": "assignment:a",
    "turn_id": "turn:a", "call_id": "call:a",
}


class Red(Exception):
    """An assertion that does not hold."""


def check(holds, claim, evidence=None):
    if not holds:
        raise Red(f"{claim}; evidence: {json.dumps(evidence, sort_keys=True, default=str)[:900]}")


def caller(**resident):
    return dict({"workspace_id": WORKSPACE, "caller_id": "caller:suite", "steering_generation": 0}, **resident)


class Wire:
    """One JSON Lines connection."""

    def __init__(self, path, timeout=60):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw", encoding="utf-8")
        self.next_id = 0

    def line(self, text):
        try:
            value = json.loads(text)
            if isinstance(value, dict):
                text = json.dumps({**ATTRIBUTION, **value})
        except ValueError:
            pass
        self.file.write(text + "\n")
        self.file.flush()
        answer = self.file.readline()
        if not answer:
            raise Red(f"the host closed the connection after {text[:200]!r}")
        return json.loads(answer)

    def call(self, op, args=None):
        self.next_id += 1
        request_id = f"r-{self.next_id}"
        response = self.line(json.dumps({"id": request_id, "op": op, "args": {} if args is None else args}))
        check(response.get("id") == request_id, f"{op}: the response echoes the request id", response)
        return response

    def ok(self, op, args=None):
        response = self.call(op, args)
        check(response.get("ok") is True, f"{op} succeeds", response)
        return response["result"]

    def refused(self, op, args, code, claim):
        response = self.call(op, args)
        check(response.get("ok") is False and (response.get("error") or {}).get("code") == code,
              f"{claim}: {op} refuses {code}", response)
        return response["error"]

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class Host:
    """The served reference host, optionally behind the break proxy."""

    def __init__(self, binary, directory, break_mode=None):
        self.binary, self.directory, self.break_mode = binary, directory, break_mode
        os.makedirs(directory, exist_ok=True)
        self.socket = os.path.join(directory, "agent.sock")
        self.state = self.socket[: -len(".sock")] + ".state"
        self.proxy_socket = os.path.join(directory, "proxy.sock")
        self.process = self.proxy = None
        self.wires = []
        self.starts = 0

    @property
    def path(self):
        return self.proxy_socket if self.break_mode else self.socket

    def start(self):
        if os.path.exists(self.socket):
            os.unlink(self.socket)
        self.starts += 1
        log = open(os.path.join(self.directory, f"serve-{self.starts}.log"), "w")
        self.process = subprocess.Popen([self.binary, "serve", "--agent-socket", self.socket],
                                        stdout=log, stderr=subprocess.STDOUT)
        wait_for(lambda: connectable(self.socket), 20, "the served host binds its socket")
        if self.break_mode and self.proxy is None:
            self.proxy = subprocess.Popen(
                [sys.executable, os.path.join(HERE, "agent_break_proxy.py"), "--listen", self.proxy_socket,
                 "--upstream", self.socket, "--mode", self.break_mode],
                stdout=subprocess.DEVNULL, stderr=open(os.path.join(self.directory, "proxy.log"), "w"))
            wait_for(lambda: connectable(self.proxy_socket), 10, "the break proxy binds its socket")
        return self

    def wire(self, timeout=60):
        wire = Wire(self.path, timeout)
        self.wires.append(wire)
        return wire

    def kill(self):
        """SIGKILL: no shutdown path runs."""
        self.process.send_signal(signal.SIGKILL)
        self.process.wait()
        for wire in self.wires:
            wire.close()
        self.wires = []

    def restart(self):
        self.kill()
        return self.start()

    def stop(self):
        for process in (self.process, self.proxy):
            if process and process.poll() is None:
                process.kill()
                process.wait()
        for wire in self.wires:
            wire.close()

    # --- durable effect evidence --------------------------------------------

    def kernel_effects(self, key):
        path = os.path.join(self.state, "effects.cardo.json")
        if not os.path.exists(path):
            return 0
        with open(path) as handle:
            nodes = json.load(handle).get("nodes", [])
        return sum(1 for node in nodes if node.get("payload", {}).get("value") == key)

    def scratch_write(self, action_id, content):
        path = os.path.join(self.state, "scratch", action_id.split(":", 1)[1])
        with open(path, "w") as handle:
            handle.write(content)
        return path

    def scratch_effects(self, action_id):
        return int(os.path.exists(os.path.join(self.state, "scratch", action_id.split(":", 1)[1])))


def connectable(path):
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.connect(path)
        return True
    except OSError:
        return False
    finally:
        probe.close()


def wait_for(probe, timeout, claim, evidence=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(0.05)
    raise Red(f"timed out: {claim}; evidence: {json.dumps(evidence, default=str)[:400]}")


# --- request builders --------------------------------------------------------------


def propose(capability, input, route, correlation=None, who=None):
    args = {"caller": who or caller(), "capability": capability, "target": TARGET, "input": input, "route": route}
    if correlation is not None:
        args["correlation"] = correlation
    return args


def corr(call, turn=None):
    value = {"conversation": "conversation:suite", "call": call}
    if turn is not None:
        value["turn"] = turn
    return value


def lookup(wire, correlation=None, action_id=None):
    args = {"correlation": correlation} if correlation is not None else {"action_id": action_id}
    response = wire.call("action.lookup", args)
    return response.get("result") if response.get("ok") else None


def status_of(wire, **key):
    result = lookup(wire, **key)
    return result["record"]["status"] if result else None


def refusal_code(record):
    decision = record.get("decision") or {}
    return (decision.get("refusal") or {}).get("code")


def background(host, op, args):
    """Send one request on its own connection and never wait for it: the held
    action it starts dies with the host."""
    wire = host.wire()

    def send():
        try:
            wire.line(json.dumps({"id": "held", "op": op, "args": args}))
        except (Red, OSError, ValueError):
            pass
    threading.Thread(target=send, daemon=True).start()


def hold_host(host, wire, name, key, pause):
    """Start a route-host proposal held at `pause` and wait until the journal
    shows it there (and, mid-provider, its effect)."""
    correlation = corr(name)
    background(host, "action.propose", propose(KERNEL, {"key": key, "pause": pause}, "host", correlation))
    expected = {"admission": "proposed", "provider": "running", "projection": "outcome_known"}[pause]
    wait_for(lambda: status_of(wire, correlation=correlation) == expected
             and (pause == "admission" or host.kernel_effects(key) == 1), 10,
             f"{name} is held at {expected}", lookup(wire, correlation=correlation))
    return correlation, lookup(wire, correlation=correlation)["record"]["action_id"]


def delegated(wire, capability, content, correlation=None):
    result = wire.ok("action.propose", propose(capability, {"content": content}, "delegated", correlation))
    check(result.get("disposition") == "proceed" and "authorization" in result,
          "a delegated proposal proceeds with an authorization", result)
    return result


# --- assertion classes -------------------------------------------------------------


def envelope(host):
    wire = host.wire()
    for request_id in ["e-1", 7]:
        response = wire.line(json.dumps({"id": request_id, "op": "action.unresolved", "args": {}}))
        check(response.get("id") == request_id and response.get("ok") is True,
              "a success echoes the caller's id verbatim", response)
        check(set(response) == {"id", "ok", "result"}, "a success line is {id, ok, result}", sorted(response))
    response = wire.line("this is not json")
    check(response.get("ok") is False and response.get("id") is None,
          "an unparseable line answers ok:false with id null", response)
    check(response["error"].get("code") == "malformed_request", "an unparseable line is malformed_request", response)
    check(set(response["error"]) == {"code", "message", "details"} and isinstance(response["error"]["details"], dict),
          "the error envelope is exactly {code, message, details} with object details", response)
    wire.ok("action.unresolved")  # the session continues
    response = wire.line(json.dumps({"id": "e-2", "op": "action.unresolved", "args": {}, "extra": 1}))
    check(response.get("id") == "e-2" and response.get("ok") is False
          and response["error"].get("code") == "malformed_request", "an unknown request field is malformed_request",
          response)
    response = wire.line(json.dumps({"id": "e-3", "args": {}}))
    check(response.get("ok") is False and response["error"].get("code") == "malformed_request",
          "a request without op is malformed_request", response)
    response = wire.line(json.dumps({"id": "e-4", "op": "action.unresolved"}))
    check(response.get("ok") is True, "args defaults to {}", response)
    error = wire.refused("no.such.operation", {}, "unknown_operation", "an unknown operation")
    check(isinstance(error.get("message"), str) and error["message"], "a refusal carries a message", error)
    wire.refused("action.unresolved", {"extra": 1}, "invalid_input", "closed argument schemas")
    args = propose(KERNEL, {"key": "envelope"}, "host")
    wire.refused("action.propose", dict(args, extra=1), "invalid_input", "an unknown propose field")
    wire.refused("action.propose", dict(args, route="sideways"), "invalid_input", "an unknown route")
    check(host.kernel_effects("envelope") == 0, "a refused malformed proposal has no effect")


def direct_only(host):
    wire = host.wire()
    for field, value in RESIDENT.items():
        correlation = corr(f"resident-{field}")
        for route, capability, input in (("host", KERNEL, {"key": f"resident-{field}"}),
                                         ("delegated", SERIAL, {"content": "resident"})):
            wire.refused("action.propose", propose(capability, input, route, correlation, caller(**{field: value})),
                         "resident_caller_in_process_only", f"a {route} proposal carrying {field}")
        check(lookup(wire, correlation=correlation) is None,
              f"a resident proposal ({field}) records no action", lookup(wire, correlation=correlation))
        check(host.kernel_effects(f"resident-{field}") == 0, f"a resident proposal ({field}) has no effect")
    wire.refused("action.propose", propose(KERNEL, {"key": "complete"}, "host", None, caller(**RESIDENT)),
                 "resident_caller_in_process_only", "a complete resident context")
    check(wire.ok("action.unresolved")["records"] == [], "nothing was admitted", None)
    result = wire.ok("action.propose", propose(KERNEL, {"key": "direct"}, "host"))
    check(result["record"]["status"] == "delivery_pending", "a direct caller is served", result)


def admission_refusal(host):
    wire = host.wire()
    correlation = corr("refused-host")
    result = wire.ok("action.propose", propose(KERNEL, {"key": "refuse"}, "host", correlation))
    check(result.get("disposition") == "refuse" and (result.get("refusal") or {}).get("code") == "proof_refused",
          "a refused route-host proposal answers disposition refuse with the refusal", result)
    record = lookup(wire, action_id=result["action_id"])["record"]
    check(record["status"] == "refused" and refusal_code(record) == "proof_refused",
          "the refusal is journaled Refused", record)
    check(record["facts"]["accepted"] is False and not record.get("provider_outcome"),
          "a refused action was never accepted or executed", record)
    check(host.kernel_effects("refuse") == 0, "a refused proposal has no effect", host.kernel_effects("refuse"))
    result = wire.ok("action.propose", propose(SERIAL, {"content": "refuse"}, "delegated"))
    check(result.get("disposition") == "refuse" and "authorization" not in result
          and (result.get("refusal") or {}).get("code") == "proof_refused",
          "a refused delegated proposal gets no authorization", result)
    record = lookup(wire, action_id=result["action_id"])["record"]
    check(record["status"] == "refused", "the delegated refusal is journaled Refused", record)
    # The refusal released nothing it never held: the next delegated action proceeds at once.
    started = time.time()
    delegated(wire, SERIAL, "after-refusal")
    check(time.time() - started < 5, "a refused delegated proposal holds no slot", time.time() - started)


def one_use(host):
    wire = host.wire()
    for capability in (SERIAL, CONCURRENT):
        granted = delegated(wire, capability, "once")
        authorization = granted["authorization"]
        check(wire.ok("action.consume", {"authorization": authorization})["final_input"] == {"content": "once"},
              "consume returns the final input", None)
        wire.refused("action.consume", {"authorization": authorization}, "dispatch_token_spent",
                     f"a second consume ({capability['name']})")
        forged = dict(authorization, opaque_token="dispatch:forged")
        response = wire.call("action.consume", {"authorization": forged})
        check(response.get("ok") is False, "a forged token never consumes", response)
        record = lookup(wire, action_id=granted["action_id"])["record"]
        check(record["status"] == "running", "one consume made one Running transition", record)
        host.scratch_write(granted["action_id"], "once")
        wire.ok("action.complete", {"authorization": authorization,
                                    "outcome": {"kind": "known", "result": {"written": "once"}}})
        response = wire.call("action.consume", {"authorization": authorization})
        check(response.get("ok") is False, "a completed authorization never consumes again", response)


def correlation_idempotency(host):
    wire = host.wire()
    # No crash: the re-propose answers from the record.
    correlation = corr("plain", turn="turn-1")
    first = wire.ok("action.propose", propose(KERNEL, {"key": "plain"}, "host", correlation))
    again = wire.ok("action.propose", propose(KERNEL, {"key": "plain"}, "host", correlation))
    check(again.get("action_id") == first.get("action_id"), "a re-propose returns the same action_id",
          {"first": first.get("action_id"), "again": again})
    check(again.get("projection") == first.get("projection") and again.get("outcome_sequence")
          == first.get("outcome_sequence"), "a settled re-propose returns the recorded projection and sequence", again)
    check(host.kernel_effects("plain") == 1, "a re-propose adds no effect", host.kernel_effects("plain"))
    # Without a turn the key is (conversation, call); a different turn is a different key.
    other = wire.ok("action.propose", propose(KERNEL, {"key": "plain-other"}, "host", corr("plain", turn="turn-2")))
    check(other["action_id"] != first["action_id"], "the turn is part of the key", other)
    # In flight: Running mid-provider, and OutcomeKnown before projection.
    running, running_id = hold_host(host, wire, "running", "running", "provider")
    known, known_id = hold_host(host, wire, "known", "known", "projection")
    proposed, proposed_id = hold_host(host, wire, "proposed", "proposed", "admission")
    for correlation, action_id, key in ((running, running_id, "running"), (known, known_id, "known")):
        answer = wire.ok("action.propose", propose(KERNEL, {"key": key}, "host", correlation))
        check(answer == {"action_id": action_id, "in_flight": True},
              f"a re-propose while {key} is in flight answers in_flight", answer)
        check(host.kernel_effects(key) == 1, f"the in-flight re-propose ({key}) adds no effect")
    # SIGKILL at each point, then re-propose after restart.
    host.restart()
    wire = host.wire()
    expected = {"proposed": (proposed, proposed_id, 0), "running": (running, running_id, 1),
                "known": (known, known_id, 1)}
    for key, (correlation, action_id, effects) in expected.items():
        answer = wire.ok("action.propose", propose(KERNEL, {"key": key}, "host", correlation))
        check(answer.get("action_id") == action_id, f"after SIGKILL at {key}, the re-propose returns the same action",
              answer)
        check(host.kernel_effects(key) == effects, f"after SIGKILL at {key}, the effect count is {effects}",
              {"count": host.kernel_effects(key), "answer": answer})
    answer = wire.ok("action.propose", propose(KERNEL, {"key": "proposed"}, "host", proposed))
    check(answer.get("disposition") == "refuse"
          and (answer.get("refusal") or {}).get("code") == "abandoned_before_decision",
          "a correlation killed at Proposed answers its Refused record, not a new admission", answer)
    for key in ("running", "known"):
        answer = wire.ok("action.propose", propose(KERNEL, {"key": key}, "host", expected[key][0]))
        check(answer.get("projection", {}).get("value", {}).get("node", "").startswith("e-"),
              f"the recovered {key} action answers its projection", answer)
    # A delegated re-propose never issues a second authorization.
    correlation = corr("delegated")
    granted = delegated(wire, CONCURRENT, "d", correlation)
    answer = wire.ok("action.propose", propose(CONCURRENT, {"content": "d"}, "delegated", correlation))
    check(answer.get("action_id") == granted["action_id"] and "authorization" not in answer,
          "a delegated re-propose answers the record without an authorization", answer)


def reopen_transitions(host):
    wire = host.wire()
    _, proposed = hold_host(host, wire, "proposed", "proposed", "admission")
    _, running = hold_host(host, wire, "running", "running", "provider")
    _, known = hold_host(host, wire, "known", "known", "projection")
    known_sequence = lookup(wire, action_id=known)["record"].get("outcome_sequence")
    prepared = delegated(wire, SERIAL, "prepared")["action_id"]
    consumed = delegated(wire, CONCURRENT, "consumed")
    wire.ok("action.consume", {"authorization": consumed["authorization"]})
    host.restart()
    wire = host.wire()
    record = lookup(wire, action_id=proposed)["record"]
    check(record["status"] == "refused" and refusal_code(record) == "abandoned_before_decision",
          "Proposed reopens Refused/abandoned_before_decision", record)
    record = lookup(wire, action_id=prepared)["record"]
    check(record["status"] == "refused" and refusal_code(record) == "abandoned_before_dispatch",
          "DispatchPrepared reopens Refused/abandoned_before_dispatch", record)
    record = lookup(wire, action_id=consumed["action_id"])["record"]
    check(record["status"] == "outcome_uncertain"
          and (record.get("reconciliation") or {}).get("disposition") == "required_after_unacknowledged_execution",
          "Running reopens OutcomeUncertain (no reconciliation declared: it stays)", record)
    record = lookup(wire, action_id=running)["record"]
    check(record["status"] == "delivery_pending"
          and (record.get("reconciliation") or {}).get("disposition") == "effect_confirmed"
          and record["facts"]["committed"] is True,
          "a route-host Running reopens OutcomeUncertain and startup ReceiptLookup settles it DeliveryPending",
          record)
    result = lookup(wire, action_id=known)
    record = result["record"]
    check(record["status"] == "delivery_pending" and record["delivered_projection"]["value"].get("node", "")
          .startswith("e-") and result.get("outcome_sequence") == known_sequence and known_sequence,
          "OutcomeKnown reopens DeliveryPending with its projection rebuilt and its outcome_sequence kept",
          {"result": result, "known_sequence": known_sequence})
    # The reopened serial slot is free: nothing delegated survives a journal-owner restart.
    started = time.time()
    delegated(wire, SERIAL, "after-reopen")
    check(time.time() - started < 5, "the serial slot is free after reopen", time.time() - started)


def uncertain_no_replay(host):
    wire = host.wire()
    correlation = corr("uncertain")
    granted = delegated(wire, SERIAL, "uncertain", correlation)
    wire.ok("action.consume", {"authorization": granted["authorization"]})
    host.scratch_write(granted["action_id"], "uncertain")
    _, running = hold_host(host, wire, "running", "running", "provider")
    host.restart()
    wire = host.wire()
    record = lookup(wire, action_id=granted["action_id"])["record"]
    check(record["status"] == "outcome_uncertain", "SIGKILL while Running reopens OutcomeUncertain", record)
    check(host.scratch_effects(granted["action_id"]) == 1, "the uncertain effect count is 1")
    answer = wire.ok("action.propose", propose(SERIAL, {"content": "uncertain"}, "delegated", correlation))
    check(answer == {"action_id": granted["action_id"], "uncertain": True},
          "a re-propose of an uncertain action answers uncertain and never replays", answer)
    listed = {entry["action_id"]: entry["status"] for entry in wire.ok("action.unresolved")["records"]}
    check(listed.get(granted["action_id"]) == "outcome_uncertain", "the uncertain action stays listed", listed)
    response = wire.call("action.complete", {"authorization": granted["authorization"],
                                             "outcome": {"kind": "known", "result": {"written": "late"}}})
    check(response.get("ok") is False, "a pre-crash authorization never completes after restart", response)
    record = lookup(wire, action_id=running)["record"]
    check(host.kernel_effects("running") == 1 and record["status"] != "running",
          "the host never re-runs a route-host effect at restart", record)
    time.sleep(0.5)
    check(host.kernel_effects("running") == 1, "no replay after startup either", host.kernel_effects("running"))


def reconcile(host):
    wire = host.wire()
    # The provider commits its effect (the receipt) and then panics: the host
    # terminalizes the action OutcomeUncertain live, with the receipt present.
    result = wire.ok("action.propose", propose(KERNEL, {"key": "panic", "pause": "panic"}, "host"))
    action_id = result["action_id"]
    check(result["record"]["status"] == "outcome_uncertain" and "outcome_sequence" not in result,
          "a provider that fails after its effect leaves the record OutcomeUncertain", result)
    check(host.kernel_effects("panic") == 1, "its receipt exists")
    reconciled = wire.ok("action.reconcile", {"action_id": action_id})
    record = reconciled["record"]
    check(record["status"] == "delivery_pending" and reconciled.get("outcome_sequence"),
          "action.reconcile confirms it: OutcomeKnown then DeliveryPending, with an outcome_sequence", reconciled)
    check(record["facts"]["committed"] is True and record["facts"]["externally_effected"] is False,
          "the reconciled effect fact comes from the descriptor (NativeMutation -> committed)", record["facts"])
    check(host.kernel_effects("panic") == 1, "reconciliation never re-executes")
    wire.refused("action.reconcile", {"action_id": action_id}, "not_uncertain", "a settled record")
    delivered = wire.ok("action.delivered", {"action_id": action_id,
                                             "outcome_sequence": reconciled["outcome_sequence"]})
    check(delivered["record"]["status"] == "delivered", "the reconciled outcome delivers", delivered)
    # A capability with no reconciliation declared is never handed to receipt lookup.
    granted = delegated(wire, SERIAL, "no-lookup")
    wire.ok("action.consume", {"authorization": granted["authorization"]})
    wire.ok("action.abandon", {"action_id": granted["action_id"], "reason": "dispatch_uncertain"})
    wire.refused("action.reconcile", {"action_id": granted["action_id"]}, "reconciliation_unavailable",
                 "a ReconciliationKind::None record")


def _delegated_recovery(host, capability):
    first = host.wire()
    prepared = delegated(first, capability, "prepared")
    second = delegated(first, capability, "running") if capability == CONCURRENT else None
    first.close()  # the executor "restarts": its authorizations are gone
    wire = host.wire()
    listed = {entry["action_id"] for entry in wire.ok("action.unresolved")["records"]}
    check(prepared["action_id"] in listed, "the lost DispatchPrepared action is listed", listed)
    record = wire.ok("action.abandon", {"action_id": prepared["action_id"], "reason": "not_dispatched"})["record"]
    check(record["status"] == "refused" and refusal_code(record) == "abandoned_before_dispatch",
          "abandon(not_dispatched) settles DispatchPrepared to Refused", record)
    response = wire.call("action.consume", {"authorization": prepared["authorization"]})
    check(response.get("ok") is False, "the discarded authorization never consumes", response)
    running = second or delegated(wire, capability, "running")
    wire.ok("action.consume", {"authorization": running["authorization"]})
    if second is None:
        wire.close()
        wire = host.wire()
    record = wire.ok("action.abandon", {"action_id": running["action_id"], "reason": "dispatch_uncertain"})["record"]
    check(record["status"] == "outcome_uncertain", "abandon(dispatch_uncertain) settles Running to OutcomeUncertain",
          record)
    started = time.time()
    following = delegated(wire, capability, "following")
    check(time.time() - started < 5, "a following delegated proposal gets the slot at once", time.time() - started)
    wire.ok("action.consume", {"authorization": following["authorization"]})
    ack = wire.ok("action.complete", {"authorization": following["authorization"],
                                      "outcome": {"kind": "known", "result": {"written": "following"}}})
    check(ack["record"]["status"] == "delivery_pending", "the following action completes normally", ack)


def delegated_recovery(host):
    _delegated_recovery(host, SERIAL)
    _delegated_recovery(host, CONCURRENT)


def concurrent_delegated(host):
    wire = host.wire()
    started = time.time()
    first = delegated(wire, CONCURRENT, "first")
    second = delegated(wire, CONCURRENT, "second")
    check(time.time() - started < 5, "two concurrent-mode authorizations are held at once", time.time() - started)
    for granted in (first, second):
        wire.ok("action.consume", {"authorization": granted["authorization"]})
    for granted in (second, first):
        host.scratch_write(granted["action_id"], "x")
        ack = wire.ok("action.complete", {"authorization": granted["authorization"],
                                          "outcome": {"kind": "known", "result": {"written": "x"}}})
        check(ack["record"]["status"] == "delivery_pending" and ack.get("outcome_sequence"),
              "each concurrent authorization completes on its own", ack)
    for granted in (first, second):
        response = wire.call("action.consume", {"authorization": granted["authorization"]})
        check(response.get("ok") is False, "a completed concurrent authorization never consumes again", response)
    # Held concurrently with a serial one: the modes do not share a slot.
    serial = delegated(wire, SERIAL, "serial")
    third = delegated(wire, CONCURRENT, "third")
    wire.ok("action.consume", {"authorization": third["authorization"]})
    wire.refused("action.consume", {"authorization": third["authorization"]}, "dispatch_token_spent",
                 "a second consume of a concurrent authorization")
    wire.ok("action.consume", {"authorization": serial["authorization"]})
    wire.refused("action.consume", {"authorization": serial["authorization"]}, "dispatch_token_spent",
                 "a second consume of a serial authorization")


def delivery_ack(host):
    events = host.wire()
    events.ok("events.subscribe")
    wire = host.wire()
    result = wire.ok("action.propose", propose(KERNEL, {"key": "ack"}, "host"))
    action_id, sequence = result["action_id"], result.get("outcome_sequence")
    check(result["record"]["status"] == "delivery_pending" and isinstance(sequence, int),
          "a route-host result is DeliveryPending with an outcome_sequence", result)
    check(lookup(wire, action_id=action_id).get("outcome_sequence") == sequence,
          "lookup returns the same outcome_sequence", lookup(wire, action_id=action_id))
    listed = {entry["action_id"] for entry in wire.ok("action.unresolved")["records"]}
    check(action_id in listed, "an unacknowledged record is unresolved", listed)
    wire.refused("action.delivered", {"action_id": action_id, "outcome_sequence": sequence + 1000},
                 "stale_outcome_sequence", "a sequence that is not this action's")
    record = wire.ok("action.delivered", {"action_id": action_id, "outcome_sequence": sequence})["record"]
    check(record["status"] == "delivered" and record["facts"]["delivered"] is True,
          "delivered with the propose sequence marks Delivered", record)
    listed = {entry["action_id"] for entry in wire.ok("action.unresolved")["records"]}
    check(action_id not in listed, "a delivered record is resolved", listed)
    # The delegated route: complete's sequence is accepted.
    granted = delegated(wire, SERIAL, "ack")
    wire.ok("action.consume", {"authorization": granted["authorization"]})
    ack = wire.ok("action.complete", {"authorization": granted["authorization"],
                                      "outcome": {"kind": "known", "result": {"written": "ack"}}})
    check(ack.get("projection", {}).get("value") == {"written": "ack"}, "complete returns the projection", ack)
    record = wire.ok("action.delivered", {"action_id": granted["action_id"],
                                          "outcome_sequence": ack["outcome_sequence"]})["record"]
    check(record["status"] == "delivered", "delivered with the complete sequence marks Delivered", record)
    # A caller that never acknowledges leaves the record DeliveryPending and listed.
    silent = wire.ok("action.propose", propose(KERNEL, {"key": "silent"}, "host"))
    time.sleep(0.3)
    listed = {entry["action_id"]: entry["status"] for entry in wire.ok("action.unresolved")["records"]}
    check(listed.get(silent["action_id"]) == "delivery_pending", "an unacknowledged record stays unresolved", listed)
    # The event stream carried the durable transitions, Delivered included.
    seen = []
    events.sock.settimeout(5)
    deadline = time.time() + 5
    while time.time() < deadline and not any(e.get("action_id") == action_id and e.get("status") == "delivered"
                                             for e in seen):
        line = events.file.readline()
        if not line:
            break
        seen.append(json.loads(line).get("event", {}))
    check(any(e.get("event_kind") == "action" and e.get("action_id") == action_id and e.get("status") == "delivered"
              for e in seen), "events.subscribe streams the Delivered transition", seen[-5:])


def unresolved_exact(host):
    wire = host.wire()
    delivered = wire.ok("action.propose", propose(KERNEL, {"key": "delivered"}, "host"))
    wire.ok("action.delivered", {"action_id": delivered["action_id"],
                                 "outcome_sequence": delivered["outcome_sequence"]})
    refused = wire.ok("action.propose", propose(KERNEL, {"key": "refuse"}, "host"))["action_id"]
    pending = wire.ok("action.propose", propose(KERNEL, {"key": "pending"}, "host"))["action_id"]
    prepared = delegated(wire, SERIAL, "prepared")["action_id"]
    consumed = delegated(wire, CONCURRENT, "consumed")
    wire.ok("action.consume", {"authorization": consumed["authorization"]})
    _, proposed = hold_host(host, wire, "proposed", "proposed", "admission")
    _, known = hold_host(host, wire, "known", "known", "projection")

    def listed():
        return {entry["action_id"]: entry["status"] for entry in wire.ok("action.unresolved")["records"]}
    expected = {pending: "delivery_pending", prepared: "dispatch_prepared", consumed["action_id"]: "running",
                proposed: "proposed", known: "outcome_known"}
    check(listed() == expected, "unresolved is exactly every non-terminal record", {"listed": listed(),
                                                                                   "expected": expected})
    check(delivered["action_id"] not in listed() and refused not in listed(), "terminal records are not listed")
    host.restart()
    wire = host.wire()
    expected = {pending: "delivery_pending", consumed["action_id"]: "outcome_uncertain", known: "delivery_pending"}
    check(listed() == expected,
          "after SIGKILL, unresolved is exactly the crash-produced OutcomeUncertain and DeliveryPending records "
          "and the survivors", {"listed": listed(), "expected": expected})


CLASSES = [envelope, direct_only, admission_refusal, one_use, correlation_idempotency, reopen_transitions,
           uncertain_no_replay, reconcile, delegated_recovery, concurrent_delegated, delivery_ack, unresolved_exact]


class Harness(Exception):
    """A setup failure (the host or break proxy never came up). It fails the
    run in both modes; under --prove-red it must not count as the class going red."""


def run_class(binary, workdir, run_check, break_mode=None):
    # Short on purpose: agent.sock must stay under the AF_UNIX path limit (104 on
    # macOS, where /tmp resolves to /private/tmp). Under --prove-red the mode is the class.
    directory = os.path.join(workdir, run_check.__name__ + ("-red" if break_mode else ""))
    shutil.rmtree(directory, ignore_errors=True)
    host = Host(binary, directory, break_mode)
    try:
        host.start()
    except Exception as failure:  # the class never ran: never evidence of red
        host.stop()
        raise Harness(f"{run_check.__name__}: the host did not start: {failure}") from failure
    try:
        run_check(host)
        return None
    except Red as failure:
        return str(failure)
    except Exception:  # a crash in the suite or a malformed answer is red too
        return traceback.format_exc(limit=4).strip()
    finally:
        host.stop()


def run_selected(args, binary, workdir, selected):
    failures = 0
    for run_check in selected:
        name = run_check.__name__
        started = time.time()
        if not args.prove_red:
            failure = run_class(binary, workdir, run_check)
            if failure is None:
                print(f"GREEN agent {name} ({time.time() - started:.1f}s)", flush=True)
            else:
                failures += 1
                print(f"RED   agent {name}: {failure}", flush=True)
            continue
        failure = run_class(binary, workdir, run_check, break_mode=name)
        if failure is None:
            failures += 1
            print(f"NOT RED agent {name}: the class held under --mode {name}", flush=True)
        else:
            print(f"RED   agent {name} under break --mode {name} (as required)", flush=True)
        if args.log_dir:
            os.makedirs(args.log_dir, exist_ok=True)
            with open(os.path.join(args.log_dir, f"{name}.red.log"), "w") as handle:
                handle.write(json.dumps({
                    "class": name, "break_mode": name, "went_red": failure is not None,
                    "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "failure": failure,
                }, indent=2) + "\n")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True, help="the cardo-proof binary")
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--class", dest="only", action="append", help="run only this class (repeatable)")
    parser.add_argument("--prove-red", action="store_true", help="run each class under its break; expect red")
    parser.add_argument("--log-dir", help="with --prove-red: where <class>.red.log goes")
    args = parser.parse_args()
    os.makedirs(args.workdir, exist_ok=True)
    workdir = os.path.realpath(args.workdir)
    binary = os.path.realpath(args.binary)
    selected = [check for check in CLASSES if not args.only or check.__name__ in args.only]
    failures = 0
    try:
        failures = run_selected(args, binary, workdir, selected)
    except Harness as failure:
        print(f"HARNESS agent {failure}", flush=True)
        return 1
    label = "went red under their break" if args.prove_red else "green"
    print(f"agent: {len(selected) - failures}/{len(selected)} {label}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
