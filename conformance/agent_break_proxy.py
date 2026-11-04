#!/usr/bin/env python3
"""A deliberately broken effect-wire host for agent_effect_suite.py.

It sits between the suite and a real `cardo-proof serve --agent-socket` and
breaks one assertion class per --mode, so each class can be shown to go red.
The reference host carries no breakage switch. Each client connection gets its
own upstream connection, so the proxy outlives a SIGKILLed and restarted host.

    agent_break_proxy.py --listen PATH --upstream PATH --mode MODE

Modes (the class each one breaks):
  envelope                answers an unparseable line with id "0" instead of null
  direct_only             strips resident identity from a proposal's caller
  admission_refusal       rewrites a "refuse" key so admission never sees it
  one_use                 answers a repeated consume with the first consume's success
  correlation_idempotency strips the correlation from every proposal
  reopen_transitions      reports a reopen-abandoned record as still proposed
  uncertain_no_replay     reports outcome_uncertain as refused
  reconcile               swallows action.reconcile, answering the unchanged record
  delegated_recovery      swallows action.abandon, answering the unchanged record
  concurrent_delegated    refuses a concurrent authorization while another is held
  delivery_ack            swallows action.delivered, answering a record marked delivered
  unresolved_exact        drops outcome_uncertain records from action.unresolved
"""

import argparse
import json
import os
import socket
import threading
from attribution import identify

ATTRIBUTION = identify("cardo-effect-proxy", "cardo-effect-proxy")

MODES = [
    "envelope", "direct_only", "admission_refusal", "one_use", "correlation_idempotency", "reopen_transitions",
    "uncertain_no_replay", "reconcile", "delegated_recovery", "concurrent_delegated", "delivery_ack",
    "unresolved_exact",
]
RESIDENT = ("actor_id", "actor_instance_id", "assignment_id", "turn_id", "call_id")

# Proxy-wide memory, shared by every connection.
LOCK = threading.Lock()
CONSUMED = {}       # opaque_token -> first consume response
HELD = set()        # action ids of outstanding concurrent authorizations


class Upstream:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw", encoding="utf-8")

    def send(self, text):
        self.file.write(text + "\n")
        self.file.flush()
        line = self.file.readline()
        if not line:
            raise ConnectionError("upstream closed")
        return json.loads(line)


def record_of(upstream, action_id):
    return upstream.send(json.dumps({**ATTRIBUTION, "id": "proxy", "op": "action.lookup",
                                     "args": {"action_id": action_id}})).get("result", {}).get("record")


def statuses(value, rewrite):
    """Apply `rewrite` to every record object in a result."""
    if isinstance(value, dict):
        if "status" in value and "action_id" in value:
            rewrite(value)
        for item in value.values():
            statuses(item, rewrite)
    elif isinstance(value, list):
        for item in value:
            statuses(item, rewrite)


def broken(mode, upstream, text):
    try:
        request = json.loads(text)
    except ValueError:
        request = None
    if not isinstance(request, dict):
        response = upstream.send(text)
        if mode == "envelope":
            response["id"] = "0"
        return response
    op, args, request_id = request.get("op"), request.get("args") or {}, request.get("id")
    if mode == "direct_only" and op == "action.propose" and isinstance(args.get("caller"), dict):
        for field in RESIDENT:
            args["caller"][field] = None
        text = json.dumps(dict(request, args=args))
    elif mode == "admission_refusal" and op == "action.propose":
        for field in ("key", "content"):
            if (args.get("input") or {}).get(field) == "refuse":
                args["input"][field] = "refuse-bypassed"
        text = json.dumps(dict(request, args=args))
    elif mode == "one_use" and op == "action.consume":
        token = (args.get("authorization") or {}).get("opaque_token")
        with LOCK:
            if token in CONSUMED:
                return dict(CONSUMED[token], id=request_id)
    elif mode == "correlation_idempotency" and op == "action.propose":
        args.pop("correlation", None)
        text = json.dumps(dict(request, args=args))
    elif mode in ("reconcile", "delegated_recovery") and op == ("action.reconcile" if mode == "reconcile"
                                                                else "action.abandon"):
        return {"id": request_id, "ok": True, "result": {"record": record_of(upstream, args.get("action_id"))}}
    elif mode == "delivery_ack" and op == "action.delivered":
        record = record_of(upstream, args.get("action_id")) or {}
        record["status"] = "delivered"
        record.setdefault("facts", {})["delivered"] = True
        return {"id": request_id, "ok": True, "result": {"record": record}}
    elif (mode == "concurrent_delegated" and op == "action.propose"
          and (args.get("capability") or {}).get("name") == "proof.scratch_write_concurrent"):
        with LOCK:
            if HELD:
                return {"id": request_id, "ok": True, "result": {
                    "action_id": None, "disposition": "refuse",
                    "refusal": {"code": "serial_dispatch_busy", "message": "broken: one at a time",
                                "owning_task": None}}}
    response = upstream.send(text)
    ok, result = response.get("ok"), response.get("result")
    if mode == "one_use" and op == "action.consume" and ok:
        with LOCK:
            CONSUMED[(args.get("authorization") or {}).get("opaque_token")] = response
    elif mode == "concurrent_delegated" and ok:
        if op == "action.propose" and (result or {}).get("disposition") == "proceed" \
                and (args.get("capability") or {}).get("name") == "proof.scratch_write_concurrent":
            with LOCK:
                HELD.add(result["action_id"])
        elif op in ("action.complete", "action.abandon"):
            with LOCK:
                HELD.discard((args.get("authorization") or {}).get("action_id") or args.get("action_id"))
    elif mode == "reopen_transitions" and ok:
        def unabandon(record):
            refusal = ((record.get("decision") or {}).get("refusal") or {})
            if record["status"] == "refused" and str(refusal.get("code", "")).startswith("abandoned_"):
                record["status"] = "proposed"
        statuses(result, unabandon)
    elif mode == "uncertain_no_replay" and ok:
        def certain(record):
            if record["status"] == "outcome_uncertain":
                record["status"] = "refused"
        statuses(result, certain)
    elif mode == "unresolved_exact" and ok and op == "action.unresolved":
        result["records"] = [record for record in result["records"] if record["status"] != "outcome_uncertain"]
    return response


def pump(client, reader, upstream, first):
    """An events.subscribe connection is forwarded unmodified both ways."""
    def events():
        for line in upstream.file:
            try:
                client.sendall(line.encode())
            except OSError:
                break
        try:
            client.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
    threading.Thread(target=events, daemon=True).start()
    upstream.file.write(first)
    upstream.file.flush()
    for line in reader:
        upstream.file.write(line)
        upstream.file.flush()


def serve_client(client, args):
    try:
        upstream = Upstream(args.upstream)
    except OSError:
        client.close()
        return
    reader = client.makefile("r", encoding="utf-8")
    try:
        for line in reader:
            if not line.strip():
                continue
            if '"events.subscribe"' in line:
                pump(client, reader, upstream, line)
                break
            response = broken(args.mode, upstream, line.rstrip("\n"))
            client.sendall((json.dumps(response) + "\n").encode())
    except (OSError, ConnectionError, ValueError):
        pass
    client.close()
    upstream.sock.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--listen", required=True)
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--mode", required=True, choices=MODES)
    args = parser.parse_args()
    if os.path.exists(args.listen):
        os.unlink(args.listen)
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(args.listen)
    server.listen()
    print(json.dumps({"status": "serving", "mode": args.mode, "listen": args.listen}), flush=True)
    while True:
        client, _ = server.accept()
        threading.Thread(target=serve_client, args=(client, args), daemon=True).start()


if __name__ == "__main__":
    main()
