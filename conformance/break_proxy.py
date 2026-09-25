#!/usr/bin/env python3
"""A deliberately broken host for the wire suite (T-08877).

It sits between the suite and a real host socket and breaks one assertion
class per --mode, so each class can be shown to go red. The hosts themselves
carry no breakage switch.

    break_proxy.py --listen PATH --upstream PATH --mode MODE --write-op OP

Modes (the class each one breaks):
  envelope     answers an unparseable line with id "0" instead of null
  discovery    drops the write operation from discovery
  fence        answers a stale-fence refusal as a success
  revision     reports a commit one revision further than it landed
  atomicity    commits the first edit of a batch the host refused
  persistence  rewrites a saved file's revision after the host wrote it
  generation   answers every registry change with generation 1
  trial        turns trial.begin into a committing write
  cells        the named projection cells: blanks refusal reasons, reports no
               trial as rebased, accepts a refused trial.apply, drops surfaces
               from load receipts and saves one revision ahead
"""

import argparse
import json
import os
import socket
import threading

STALE = {"stale_revision", "stale_session", "revision_conflict", "session_mismatch"}


class Upstream:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw", encoding="utf-8")

    def send(self, text):
        self.file.write(text + "\n")
        self.file.flush()
        return self.file.readline()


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
    if mode == "trial" and op == "trial.begin":
        committed = json.loads(upstream.send(json.dumps(dict(request, op=write_op))))
        return {"id": request.get("id"), "ok": True, "result": {"trial_id": "never-a-trial"},
                "committed_instead": committed.get("ok")}
    response = json.loads(upstream.send(text))
    ok, result, error = response.get("ok"), response.get("result"), response.get("error") or {}
    if mode == "discovery":
        entries = result.get("operations") if isinstance(result, dict) else result
        if isinstance(entries, list):
            entries[:] = [entry for entry in entries if not (isinstance(entry, dict) and entry.get("name") == write_op)]
    elif mode == "fence" and ok is False and error.get("code") in STALE:
        response = {"id": response.get("id"), "ok": True, "result": {}}
    elif mode == "revision" and ok and op == write_op:
        if "receipt" in response:
            response["receipt"]["revision_after"] += 1
        if isinstance(result, dict) and "revision" in result:
            result["revision"] += 1
    elif mode == "atomicity" and ok is False and op == write_op and len(args.get("edits") or []) > 1:
        upstream.send(json.dumps(dict(request, args=dict(args, edits=args["edits"][:1]))))
    elif mode == "persistence" and ok and op == "document.save":
        path = (result or {}).get("path") or args.get("path")
        with open(path) as handle:
            saved = json.load(handle)
        saved["revision"] += 5
        with open(path, "w") as handle:
            handle.write(json.dumps(saved, indent=2) + "\n")
    elif mode == "generation" and ok and isinstance(result, dict):
        for key in ("generation", "epoch"):
            if key in result and op.startswith(("registry.", "provider.")) and op != "provider.inspect":
                result[key] = 1
    elif mode == "cells":
        if isinstance(error.get("details"), dict) and "reason" in error["details"]:
            error["details"]["reason"] = "internal"
        if isinstance(response.get("receipt"), dict) and response["receipt"].get("rebased"):
            response["receipt"]["rebased"] = False
        if op == "trial.apply" and ok is False:
            response = {"id": response.get("id"), "ok": True, "result": {}}
        if op == "document.load" and ok:
            result.pop("surfaces", None)
        if op == "document.save" and ok and isinstance(result, dict) and "revision" in result:
            with open(result["path"]) as handle:
                saved = json.load(handle)
            saved["revision"] += 1
            with open(result["path"], "w") as handle:
                handle.write(json.dumps(saved, indent=2) + "\n")
    return response


def serve_client(client, args):
    upstream = Upstream(args.upstream)
    reader = client.makefile("r", encoding="utf-8")
    for line in reader:
        if not line.strip():
            continue
        response = broken(args.mode, args.write_op, upstream, line.rstrip("\n"))
        client.sendall((json.dumps(response) + "\n").encode())
    client.close()
    upstream.sock.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--listen", required=True)
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--mode", required=True, choices=[
        "envelope", "discovery", "fence", "revision", "atomicity", "persistence", "generation", "trial", "cells"])
    parser.add_argument("--write-op", required=True)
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
