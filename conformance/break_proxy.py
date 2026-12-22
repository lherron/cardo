#!/usr/bin/env python3
"""A deliberately broken host for the wire suite (T-08877).

It sits between the suite and a real host socket and breaks one assertion
class per --mode, so each class can be shown to go red. The hosts themselves
carry no breakage switch.

    break_proxy.py --listen PATH --upstream PATH --mode MODE --write-op OP

Modes (the class each one breaks):
  migration_generation  a refused type change reports a replaced generation
  migration_partial     one node in a migration remains at its old version
  migration_history     one undo leaves one node at its new version
  derived_eager, derived_session, derived_reload
               forget eager job invalidation at commit, at graph close/open,
               or at a directory's hot reload (registry_changed)
  hot_replace  a failed hot load that replaces the generation: a kernel.status
               whose last hot change was refused reads as reloaded, one
               generation further (design §3.6's hot break mode)
  envelope     answers an unparseable line with id "0" instead of null
  discovery    drops the write operation from discovery and empties node_types
               in the discovery object
  fence        answers a stale-fence refusal as a success
  revision     reports a commit one revision further than it landed
  atomicity    commits the first edit of a batch the host refused
  batch_partial
               a refused graph.batch whose refusal names call k > 0: sends
               calls 0..k-1 again as their own batch, so the earlier calls
               land, then answers the refusal (wire v3 §7.1)
  batch_blind  sends every graph.batch with its calls reversed, as a kernel
               that applied each call to the committed graph would leave
               them: no call sees the ones before it
  persistence  rewrites a saved file's revision after the host wrote it
  generation   answers every registry change with generation 1
  cells        the named projection cells: blanks refusal reasons, drops
               surfaces from load receipts and saves one revision ahead
  ingest       the ingest class: eats ingest.wake (answers a plausible ok
               without forwarding it) and, on an events.subscribe connection,
               drops every ingest.settled event from the stream
  drop_cursor_write
               the ingest_ledger class: before forwarding a document.open
               that names a source file, removes every cardo.ingest_cursor
               node from that file, which is what a host whose ingest commits
               omitted the cursor node leaves on disk (projections v1 §8)
  query        the query class: forwards query.subscribe and its reply but
               drops every diff line on that connection
  refusal_detail
               blanks error.details to {} on every refusal
  replay       eats the ring: answers every events.subscribe that carries
               after with a lag refusal and never forwards it; subscribes
               without after are forwarded
  read_settlement_value
               gives every successful result.settled event that has no
               value a value of null, as a host that settles a read with its
               result would (wire v3 §11)
  durable      eats the ledger: answers every events.subscribe that names a
               ledger source (a source other than kernel) and carries after
               with a lag refusal and never forwards it (`docs/cardo-wire-v3.md` §13)
  restart      forgets the incarnation: strips incarnation from every
               events.subscribe before forwarding it, so a resume naming a
               previous process's incarnation reaches the host as a bare
               {after} (the cardo-ui restart bug, `docs/cardo-wire-v3.md` §12, check 3)
  node_verbs   answers every edit_refused refusal as {ok: true, result: {}}
               (a refused verb changed nothing, so the lie is the answer)
  resources    drops the window suffix from every resource.attach
               descriptor.target (the HRCMac failure that lands a surface on
               the blank broker window)
  idempotency  forgets the key: learns each operation's idempotency field
               from the registry.discover replies it forwards, and strips that
               field from every later request for the operation, so a resend
               reaches the host as a fresh call (`docs/cardo-wire-v3.md` §16)
  subscriptions
               knows only running drivers: drops every dormant entry from a
               subscriptions.status reply, and every fence a dormant
               consumer holds (the blocker spec 1 §7 R6 makes visible)
  no_resync    rebuild_live's deleted-unread leg: strips resync_every_ms from
               every ingest.attach, so the host never runs a resync pass
               (projections v1 §2.1, §8)
  skip_sweep, snapshot_pages, more_means_caught_up, no_span
               host breaks: the proxy forwards unchanged, and the class serves
               its host's redproof build with the break named in
               CARDO_RUNTIME_BREAK and CARDO_PROOF_BREAK (projections v1 §8;
               no_span: `docs/cardo-wire-v3.md` §27)
  routing      swallows routed.retire, leaving the selected owner alive
  unowned_detach
               refuses session.shutdown owner_required on an unselected routed
               connection, as a wire that routes the detach to an owner would
  held         withholds requests behind a declared held operation until its
               answer has passed, learning holds from forwarded discovery
  owners       protocol 3's per-request owner, forgotten: strips the
               top-level owner from every request, so each lands on the
               default owner (or refuses owner_required where there is none)
  cause        a kernel without cause propagation: strips cause from every request envelope,
               reply receipt and receipt result, and from every receipt and
               ingest.settled event's detail (`docs/cardo-wire-v3.md` §18)
  undescribed  answers an activation_refused that carries an
               undescribed_argument violation as {generation: 1}, as a kernel
               that enables a provider with undescribed input fields would
  example      answers an activation_refused that carries an example
               violation as {generation: 1}, as a kernel that never checks
               an example against the input schema would
  narrow       forwards every registry.discover as {}, so a narrow read is
               answered with the whole discovery
  card_budget  pads every card a registry.discover answers past its budget,
               leaving its reported tokens alone
  (undescribed, example, narrow and card_budget break discovery_suite.py's
  classes, wire v3 §4.1 to §4.3.)

"""

import argparse
import json
import os
import socket
import threading

STALE = {"stale_revision", "stale_session", "revision_conflict", "session_mismatch"}

def ownerless(line):
    """--mode owners: a request line without its top-level owner."""
    try:
        request = json.loads(line)
    except ValueError:
        return line
    if isinstance(request, dict) and "owner" in request:
        del request["owner"]
        return json.dumps(request) + ("\n" if line.endswith("\n") else "")
    return line
# --mode idempotency: operation -> its declared key field, shared by every
# connection, learned from discovery replies.
KEY_FIELDS = {}
HOLD_OPS = set()


class Upstream:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw", encoding="utf-8")

    def send(self, text):
        self.file.write(text + "\n")
        self.file.flush()
        return self.file.readline()


def drop_cursors(path):
    """--mode drop_cursor_write: the saved document without its ingest cursors."""
    with open(path) as handle:
        saved = json.load(handle)
    saved["nodes"] = [node for node in saved.get("nodes", []) if node.get("type") != "cardo.ingest_cursor"]
    with open(path, "w") as handle:
        handle.write(json.dumps(saved, indent=2) + "\n")


def broken(mode, write_op, upstream, text):
    try:
        request = json.loads(text)
    except ValueError:
        request = None
    if not isinstance(request, dict):
        response = json.loads(upstream.send(text))
        if mode == "envelope":
            response["id"] = "0"
        return response
    op, args = request.get("op"), request.get("args") or {}

    if mode == "routing" and op == "routed.retire":
        return {"id": request.get("id"), "ok": True, "result": {"retired": args.get("name")}}
    if mode == "unowned_detach" and op == "session.shutdown":
        return {"id": request.get("id"), "ok": False, "error": {
            "code": "owner_required", "message": "select an owner first", "details": {}}}
    if mode == "cause" and "cause" in request:
        del request["cause"]
        text = json.dumps(request)
    if mode == "idempotency" and isinstance(args, dict) and KEY_FIELDS.get(op) in args:
        del args[KEY_FIELDS[op]]
        text = json.dumps(dict(request, args=args))
    if mode == "no_resync" and op == "ingest.attach" and isinstance(args, dict) and "resync_every_ms" in args:
        del args["resync_every_ms"]
        text = json.dumps(dict(request, args=args))
    if mode == "drop_cursor_write" and op == "graph.open" and isinstance(args.get("source"), str):
        drop_cursors(args["source"])
    if mode == "batch_blind" and op == "graph.batch" and isinstance(args.get("calls"), list):
        text = json.dumps(dict(request, args=dict(args, calls=args["calls"][::-1])))
    if mode == "narrow" and op == "registry.discover" and args:
        text = json.dumps(dict(request, args={}))
    if mode == "ingest" and op == "ingest.wake":
        return {"id": request.get("id"), "ok": True,
                "result": {"graph": args.get("graph"), "binding": args.get("binding"),
                           "state": "running"}}
    response = json.loads(upstream.send(text))
    ok, result, error = response.get("ok"), response.get("result"), response.get("error") or {}
    if mode == "migration_history" and ok and op == "graph.undo":
        upstream.migration_undone = True
    if mode == "idempotency" and ok and op == "registry.discover" and isinstance(result, dict):
        for entry in result.get("operations") or []:
            if isinstance(entry, dict) and isinstance(entry.get("idempotency"), dict):
                KEY_FIELDS[entry["name"]] = entry["idempotency"]["field"]
    if mode == "discovery_errors" and ok and op == "registry.discover" and isinstance(result, dict):
        result["errors"] = [entry for entry in result.get("errors", [])
                            if entry.get("code") != "malformed_request"]
    if mode == "discovery":
        entries = result.get("operations") if isinstance(result, dict) else result
        if isinstance(entries, list):
            entries[:] = [entry for entry in entries if not (isinstance(entry, dict) and entry.get("name") == write_op)]
        if isinstance(result, dict) and isinstance(result.get("node_types"), list):
            result["node_types"] = []
    elif mode == "node_verbs" and ok is False and error.get("code") == "edit_refused":
        response = {"id": response.get("id"), "ok": True, "result": {}}
    elif mode == "resources" and ok and op == "resource.attach" and isinstance(result, dict):
        descriptor = result.get("descriptor") or {}
        if isinstance(descriptor.get("target"), str):
            descriptor["target"] = descriptor["target"].split(":")[0]
    elif mode == "fence" and ok is False and error.get("code") in STALE:
        response = {"id": response.get("id"), "ok": True, "result": {}}
    elif mode == "revision" and ok and op == write_op:
        if "receipt" in response:
            response["receipt"]["revision_after"] += 1
        if isinstance(result, dict) and "revision" in result:
            result["revision"] += 1
    elif mode == "atomicity" and ok is False and op == write_op and len(args.get("edits") or []) > 1:
        upstream.send(json.dumps(dict(request, args=dict(args, edits=args["edits"][:1]))))
    elif mode == "batch_readonly" and ok is False and op == "graph.batch":
        response["error"]["details"] = {}
    elif mode == "batch_partial" and ok is False and op == "graph.batch":
        index = ((error.get("details") or {}).get("call") or {}).get("index")
        if isinstance(index, int) and index > 0:
            upstream.send(json.dumps(dict(request, args=dict(args, calls=args["calls"][:index]))))
    elif mode == "persistence" and ok and op == "graph.save":
        path = (result or {}).get("path") or args.get("path")
        with open(path) as handle:
            saved = json.load(handle)
        saved["revision"] += 5
        with open(path, "w") as handle:
            handle.write(json.dumps(saved, indent=2) + "\n")
    elif mode == "migration_generation" and ok and op == "kernel.status" and isinstance(result, dict):
        hot = (result.get("changes") or {}).get("hot") or {}
        if hot.get("code", "").startswith("type_change_"):
            result["generation"] += 1
    elif mode in ("migration_partial", "migration_history") and ok and op == "graph.inspect":
        nodes = result.get("nodes") or []
        version = 2 if mode == "migration_partial" else 1
        if nodes and (mode != "migration_history" or getattr(upstream, "migration_undone", False)) and all(n.get("schema_version") == version for n in nodes):
            if mode == "migration_partial":
                nodes[0]["schema_version"] = 1
                nodes[0]["payload"].pop("summary", None)
            else:
                nodes[0]["schema_version"] = 2
                nodes[0]["payload"]["summary"] = nodes[0]["payload"]["title"]
    elif mode == "embed_status" and ok and op == "kernel.status" and isinstance(result, dict):
        result.pop("protocol", None)
    elif mode == "hot_replace" and ok and op == "kernel.status" and isinstance(result, dict):
        hot = (result.get("changes") or {}).get("hot") or {}
        if hot.get("outcome") == "refused":
            hot["outcome"] = "reloaded"
            result["generation"] = (result.get("generation") or 0) + 1
    elif mode in ("derived_eager", "derived_session", "derived_reload") and ok and op == "job.status":
        # A host that forgot eager invalidation still exposes the previous
        # publication state. The suite must fail on its own state assertion.
        reason = (result.get("invalidation") or {}).get("reason")
        reasons = {"derived_eager": {"revision_changed"}, "derived_reload": {"registry_changed"}}.get(
            mode, {"graph_closed", "graph_opened", "graph_replaced"})
        if result.get("state") == "obsolete" and reason in reasons:
            result["state"] = result["invalidation"]["previous_state"]
    elif mode == "generation" and ok and isinstance(result, dict):
        for key in ("generation", "epoch"):
            if key in result and op.startswith(("registry.", "provider.")) and op != "provider.inspect":
                result[key] = 1
    elif mode == "subscriptions" and ok and op == "subscriptions.status" and isinstance(result, dict):
        result["subscriptions"] = [entry for entry in result.get("subscriptions", [])
                                   if entry.get("state") != "dormant"]
        result["fences"] = {source: fence for source, fence in (result.get("fences") or {}).items()
                            if fence.get("holder_state") != "dormant"}
    elif mode == "cause" and ok:
        for receipt in (response.get("receipt"), result):
            if isinstance(receipt, dict) and "receipt_id" in receipt:
                receipt.pop("cause", None)
    elif mode in ("undescribed", "example") and ok is False and error.get("code") == "activation_refused":
        rule = "undescribed_argument" if mode == "undescribed" else "example"
        if any(v.get("rule") == rule for v in (error.get("details") or {}).get("violations") or []):
            response = {"id": response.get("id"), "ok": True, "result": {"generation": 1}}
    elif mode == "card_budget" and ok and op == "registry.discover" and isinstance(result, dict):
        card = result.get("card")
        if isinstance(card, dict) and isinstance(card.get("text"), str):
            card["text"] += "padding " * (4 * int(card.get("budget") or 0)) + "\n"
    elif mode == "refusal_detail" and ok is False and isinstance(response.get("error"), dict):
        response["error"]["details"] = {}
    elif mode == "cells":
        if isinstance(error.get("details"), dict) and "reason" in error["details"]:
            error["details"]["reason"] = "internal"
        if op == "document.load" and ok:
            result.pop("surfaces", None)
        if op == "graph.save" and ok and isinstance(result, dict) and "revision" in result:
            with open(result["path"]) as handle:
                saved = json.load(handle)
            saved["revision"] += 1
            with open(result["path"], "w") as handle:
                handle.write(json.dumps(saved, indent=2) + "\n")
    return response


def lag_refusal(text):
    """--mode replay: a plausible off-ring refusal for a subscribe with after."""
    request = json.loads(text)
    after = request["args"]["after"]
    return {"id": request.get("id"), "ok": False, "error": {
        "code": "lag", "message": "cursor is off the event ring",
        "details": {"after": after, "oldest": after + 1, "newest": after + 1}}}


def ledger_resume(line):
    """--mode durable: a resume on a ledger source."""
    request = json.loads(line)
    return resumes(line) and request["args"].get("source") not in (None, "kernel")


def ledger_lag_refusal(text):
    """--mode durable: a plausible lag for a ledger resume."""
    request = json.loads(text)
    args = request["args"]
    return {"id": request.get("id"), "ok": False, "error": {
        "code": "lag", "message": "cursor is below the ledger's floor",
        "details": {"source": args["source"], "after": args["after"], "floor": args["after"] + 1}}}


def forgetful(line):
    """--mode restart: an events.subscribe line without its incarnation."""
    try:
        request = json.loads(line)
    except ValueError:
        return line
    if (isinstance(request, dict) and request.get("op") == "events.subscribe"
            and isinstance(request.get("args"), dict) and "incarnation" in request["args"]):
        del request["args"]["incarnation"]
        return json.dumps(request) + "\n"
    return line


def resumes(line):
    try:
        request = json.loads(line)
    except ValueError:
        return False
    return (isinstance(request, dict) and request.get("op") == "events.subscribe"
            and isinstance(request.get("args"), dict) and "after" in request["args"])


def dropped(mode, line):
    """Whether a subscribed connection's line is eaten under `mode`."""
    if mode == "ingest":
        return line.get("event", {}).get("kind") == "ingest.settled"
    return mode == "query" and "diff" in line


def uncaused(line):
    """--mode cause: an event line without its detail's cause."""
    detail = json.loads(line).get("event", {}).get("detail")
    if not (isinstance(detail, dict) and "cause" in detail):
        return line
    parsed = json.loads(line)
    del parsed["event"]["detail"]["cause"]
    return json.dumps(parsed) + "\n"


def valued(line):
    """--mode read_settlement_value: a successful settlement with a value."""
    event = json.loads(line).get("event", {})
    outcome = (event.get("detail") or {}).get("Command") if event.get("kind") == "result.settled" else None
    member = next((outcome[k] for k in ("Succeeded", "Read") if isinstance(outcome, dict)
                   and isinstance(outcome.get(k), dict)), None)
    if member is None or "value" in member:
        return line
    member["value"] = None
    return json.dumps({"event": event}) + "\n"


def subscribed(client, reader, upstream, first, mode):
    """A subscribed connection: pump both ways, dropping the mode's lines."""
    def events():
        for line in upstream.file:
            if dropped(mode, json.loads(line)):
                continue
            if mode == "cause":
                line = uncaused(line)
            if mode == "read_settlement_value":
                line = valued(line)
            try:
                client.sendall(line.encode())
            except OSError:
                break
        try:
            client.shutdown(socket.SHUT_RDWR)  # the host closed the stream (lag)
        except OSError:
            pass
    threading.Thread(target=events, daemon=True).start()
    upstream.file.write(first)
    upstream.file.flush()
    try:
        for line in reader:
            # A refused subscribe leaves the connection free to subscribe again.
            upstream.file.write(forgetful(line) if mode == "restart" else ownerless(line) if mode == "owners" else line)
            upstream.file.flush()
    except OSError:
        pass


def serve_held(client, args):
    """Forward freely until a declared held call; serialize behind its answer."""
    upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    upstream.connect(args.upstream)
    condition = threading.Condition()
    pending = set()
    closed = False

    def answers():
        nonlocal closed
        try:
            with upstream.makefile("r", encoding="utf-8") as reader:
                for line in reader:
                    response = json.loads(line)
                    result = response.get("result")
                    if isinstance(result, dict):
                        for op in result.get("operations", []):
                            if op.get("holds") is True:
                                HOLD_OPS.add(op["name"])
                    client.sendall(line.encode())
                    with condition:
                        pending.discard(response.get("id"))
                        condition.notify_all()
        except OSError:
            pass
        finally:
            with condition:
                closed = True
                condition.notify_all()
            try:
                client.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    threading.Thread(target=answers, daemon=True).start()
    try:
        with client.makefile("r", encoding="utf-8") as reader:
            for line in reader:
                try:
                    request = json.loads(line)
                except ValueError:
                    request = {}
                with condition:
                    condition.wait_for(lambda: not pending or closed)
                    if closed:
                        break
                    if isinstance(request, dict) and request.get("op") in HOLD_OPS:
                        pending.add(request.get("id"))
                upstream.sendall(line.encode())
    finally:
        try:
            upstream.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        upstream.close()
        client.close()


def serve_client(client, args):
    if args.mode == "held":
        serve_held(client, args)
        return
    upstream = Upstream(args.upstream)
    reader = client.makefile("r", encoding="utf-8")
    for line in reader:
        if not line.strip():
            continue
        if args.mode == "replay" and resumes(line):
            client.sendall((json.dumps(lag_refusal(line)) + "\n").encode())
            continue
        if args.mode == "durable" and ledger_resume(line):
            client.sendall((json.dumps(ledger_lag_refusal(line)) + "\n").encode())
            continue
        if args.mode == "restart":
            line = forgetful(line)
        if args.mode == "owners":
            line = ownerless(line)
        if (args.mode in ("ingest", "replay", "query", "restart", "durable", "subscriptions", "cause",
                          "no_resync", "skip_sweep", "snapshot_pages", "more_means_caught_up", "no_span", "routing", "unowned_detach",
                          "owners", "read_settlement_value")
                and '"events.subscribe"' in line
                or args.mode == "query" and '"query.subscribe"' in line):
            subscribed(client, reader, upstream, line, args.mode)
            break
        response = broken(args.mode, args.write_op, upstream, line.rstrip("\n"))
        client.sendall((json.dumps(response) + "\n").encode())
    client.close()
    upstream.sock.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--listen", required=True)
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--mode", required=True, choices=[
        "held", "envelope", "discovery", "discovery_errors", "fence", "revision", "atomicity", "persistence", "generation", "cells",
        "ingest", "query", "replay", "restart", "durable", "node_verbs", "refusal_detail", "resources",
        "idempotency", "subscriptions", "drop_cursor_write", "cause", "no_resync", "skip_sweep",
        "snapshot_pages", "more_means_caught_up", "no_span", "routing", "unowned_detach",
        "owners", "undescribed", "example", "narrow", "card_budget", "derived_eager", "derived_session",
        "derived_reload", "hot_replace", "embed_status", "batch_partial", "batch_blind", "batch_readonly",
        "migration_generation", "migration_partial", "migration_history", "read_settlement_value"])
    parser.add_argument("--write-op", required=True)
    parser.add_argument("--protocol", type=int, choices=[3], default=3)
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
