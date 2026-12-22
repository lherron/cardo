#!/usr/bin/env python3
"""The reload contract's hot and warm levels (design cardo-lattice-v1.md §3.6),
graded on the reference app: `cardo-proof serve --protocol 3` with a
directory loaded at run time.

    reload_suite.py --binary PATH --workdir DIR [--prove-red --log-dir DIR]

Classes:
  hot   a second handler file is live with no command, by one registry.reloaded
        and a generation one higher; a file with an unannotated parameter is a
        refused registry.reloaded that leaves the running generation serving,
        with status naming the file and its fix; fixing it makes it live
  warm  a changed program file restarts that program alone: one
        program.restarted with a new pid, and the directory's handler process
        is untouched

Break mode (the hot level's of §3.6): `break_proxy.py --mode hot_replace`, a
failed load that replaces the generation. Red fails on the class assertion
"hot: a failed load leaves the running generation serving". The warm level's
break mode, a restarted program whose operations vanish from discovery, is
graded with program operations (T-13542).

Waits are on events: each file change is followed by reading the kernel's
event stream until its registry.reloaded or program.restarted arrives. The
socket timeout is only a failure bound.
"""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import textwrap
import time

from harness import listening

HERE = os.path.dirname(os.path.abspath(__file__))
RED_CLAIM = "hot: a failed load leaves the running generation serving"


class Wire:
    def __init__(self, path, timeout=30):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.timeout = timeout
        self.sock.settimeout(timeout)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw")
        self.next = 0

    def call(self, op, args=None):
        self.next += 1
        self.file.write(json.dumps({"id": self.next, "op": op, "args": args or {}}) + "\n")
        self.file.flush()
        return json.loads(self.file.readline())

    def ok(self, op, args=None):
        reply = self.call(op, args)
        assert reply.get("ok") is True, f"{op} refused: {json.dumps(reply)}"
        return reply["result"]

    def event(self, kind):
        """The next event of `kind` on a subscribed connection."""
        deadline = time.monotonic() + self.timeout
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, f"timed out waiting for {kind}"
            self.sock.settimeout(remaining)
            line = self.file.readline()
            assert line, f"the event stream ended before {kind}"
            event = json.loads(line).get("event") or {}
            if event.get("kind") == kind:
                return event

    def close(self):
        self.file.close()
        self.sock.close()


def save(path, text):
    """An editor's save: a temporary file beside it, renamed over it."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temp = os.path.join(os.path.dirname(path), "." + os.path.basename(path) + ".tmp")
    with open(temp, "w") as f:
        f.write(textwrap.dedent(text).lstrip())
    os.replace(temp, path)


ECHO = '''
    import os
    from cardo import operation

    @operation("rl.echo", graph=None, effect="read")
    def echo(text: str) -> dict:
        """Echo text back.

        :param text: What to echo.
        """
        return {"echo": text, "pid": os.getpid()}
'''

MORE = '''
    from cardo import operation

    @operation("rl.more", graph=None, effect="read")
    def more() -> dict:
        """Answer from a second handler file."""
        return {"more": True}
'''

BAD = '''
    from cardo import operation

    @operation("rl.bad", graph=None, effect="read")
    def bad(text) -> dict:
        """A handler whose parameter has no annotation.

        :param text: What to echo.
        """
        return {"bad": text}
'''

TICKER = '''
    def main(program):
        while True:
            program.wait(1)
'''


def hot_checks(w, directory, subscribe, check):
    status = w.ok("kernel.status")
    pid, incarnation, generation = status["pid"], status["incarnation"], status["generation"]
    handler = next(d for d in status["dirs"] if d["name"] == "rl")["handler_pid"]
    events = subscribe()
    save(os.path.join(directory, "operations", "more.py"), MORE)
    reloaded = events.event("registry.reloaded")
    after = w.ok("kernel.status")
    check(reloaded["detail"]["outcome"] == "reloaded" and w.ok("rl.more") == {"more": True}
          and after["generation"] == generation + 1 == reloaded["detail"]["generation"]
          and (after["pid"], after["incarnation"]) == (pid, incarnation),
          "hot: a second handler file is live with no command, one generation higher",
          {"event": reloaded["detail"], "generation": [generation, after["generation"]]})
    generation, handler = after["generation"], next(d for d in after["dirs"] if d["name"] == "rl")["handler_pid"]
    save(os.path.join(directory, "operations", "bad.py"), BAD)
    refused = events.event("registry.reloaded")
    after = w.ok("kernel.status")
    hot = after["changes"]["hot"]
    check(refused["detail"]["outcome"] == "refused" and hot["outcome"] == "refused"
          and after["generation"] == generation
          and next(d for d in after["dirs"] if d["name"] == "rl")["handler_pid"] == handler
          and w.ok("rl.echo", {"text": "x"})["pid"] == handler,
          RED_CLAIM, {"hot": hot.get("outcome"), "generation": [generation, after["generation"]]})
    violation = next((v for v in hot["violations"] if v["path"].startswith("operations/bad.py")), {})
    check(violation.get("rule") == "unannotated_parameter" and violation.get("fix"),
          "hot: status names the file and its fix", violation)
    save(os.path.join(directory, "operations", "bad.py"), BAD.replace("def bad(text)", "def bad(text: str)"))
    fixed = events.event("registry.reloaded")
    check(fixed["detail"]["outcome"] == "reloaded" and w.ok("rl.bad", {"text": "y"}) == {"bad": "y"}
          and fixed["detail"]["generation"] == generation + 1,
          "hot: fixing the file makes it live", fixed["detail"])
    events.close()


def hot(path, directory, timeout=60, event_path=None):
    """Hot reload on a product socket and isolated probe directory."""
    w = Wire(path, timeout)
    streams = []
    def subscribe():
        events = Wire(event_path or path, timeout)
        events.ok("events.subscribe", {"kinds": ["registry.reloaded"]})
        streams.append(events)
        return events
    def check(ok, claim, evidence):
        assert ok, claim + ": " + json.dumps(evidence)
    try:
        save(os.path.join(directory, "app.json"), json.dumps({"name": "rl"}))
        save(os.path.join(directory, "operations", "echo.py"), ECHO)
        loaded = w.ok("kernel.status").get("dirs", [])
        if not any(os.path.realpath(d.get("path", "")) == os.path.realpath(directory) for d in loaded):
            w.ok("kernel.load", {"path": directory})
        hot_checks(w, directory, subscribe, check)
    finally:
        for stream in streams:
            stream.close()
        w.close()


def run(binary, workdir, only, broken=False):
    root = os.path.join(workdir, "r" if broken else "g")
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(root)
    err = open(os.path.join(root, "stderr"), "w")
    kernel = subprocess.Popen([binary, "serve", "--protocol", "3", "--root", root],
                              stdout=subprocess.DEVNULL, stderr=err)
    proxy = None
    try:
        path = os.path.join(root, "run", "cardo-proof", "kernel.sock")
        until = time.monotonic() + 20
        while not listening(path):
            assert time.monotonic() < until, "the reference app did not serve"
            time.sleep(0.02)
        graded = path
        if broken:
            graded = os.path.join(root, "proxy.sock")
            proxy = subprocess.Popen([sys.executable, os.path.join(HERE, "break_proxy.py"), "--listen", graded,
                                      "--upstream", path, "--mode", "hot_replace", "--protocol", "3",
                                      "--write-op", "node.set"], stdout=err, stderr=err)
            until = time.monotonic() + 5
            while not listening(graded):
                assert time.monotonic() < until, "the proxy did not start"
                time.sleep(0.01)
        w = Wire(graded)

        def check(ok, claim, evidence):
            assert ok, claim + ": " + json.dumps(evidence)
            print("PASS " + claim + " " + json.dumps(evidence)[:400], flush=True)

        def subscribe():
            events = Wire(path)
            events.ok("events.subscribe", {"kinds": ["registry.reloaded", "program.restarted"]})
            return events

        directory = os.path.join(root, "src", "rl")
        save(os.path.join(directory, "app.json"), json.dumps({"name": "rl"}))
        save(os.path.join(directory, "operations", "echo.py"), ECHO)
        if only in (None, "warm"):
            save(os.path.join(directory, "programs", "ticker.py"), TICKER)
        w.ok("kernel.load", {"path": directory})
        status = w.ok("kernel.status")
        pid, incarnation, generation = status["pid"], status["incarnation"], status["generation"]
        handler = next(d for d in status["dirs"] if d["name"] == "rl")["handler_pid"]
        if only in (None, "hot"):
            hot_checks(w, directory, subscribe, check)
            handler = next(d for d in w.ok("kernel.status")["dirs"] if d["name"] == "rl")["handler_pid"]
        if only in (None, "warm"):
            def ticker():
                return next(p for p in w.ok("kernel.health")["programs"] if p["name"] == "rl.ticker")

            first = ticker()
            events = subscribe()
            save(os.path.join(directory, "programs", "ticker.py"), TICKER + "# changed\n")
            restarted = events.event("program.restarted")
            events.close()
            after = w.ok("kernel.status")
            check(restarted["detail"]["program"] == "rl.ticker" and restarted["detail"]["state"] == "running"
                  and restarted["detail"]["pid"] not in (None, first.get("pid"))
                  and next(d for d in after["dirs"] if d["name"] == "rl")["handler_pid"] == handler
                  and after["generation"] == restarted["detail"]["generation"],
                  "warm: a changed program restarts alone with a new pid",
                  {"before": first.get("pid"), "event": restarted["detail"]})
        w.ok("kernel.stop")
        kernel.wait(timeout=30)
    finally:
        if proxy is not None:
            proxy.terminate()
            proxy.wait(timeout=10)
        if kernel.poll() is None:
            kernel.terminate()
            kernel.wait(timeout=30)
        err.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--prove-red", action="store_true")
    parser.add_argument("--log-dir")
    args = parser.parse_args()
    run(args.binary, args.workdir, None)
    if args.prove_red:
        try:
            run(args.binary, args.workdir, "hot", True)
        except AssertionError as error:
            if RED_CLAIM not in str(error):
                raise
            evidence = "RED hot failed its own assertion: " + str(error)
            print(evidence, flush=True)
            if args.log_dir:
                os.makedirs(args.log_dir, exist_ok=True)
                with open(os.path.join(args.log_dir, "hot.out"), "w") as f:
                    f.write(evidence + "\n")
        else:
            raise AssertionError("break proxy hot_replace did not fail the hot class")


if __name__ == "__main__":
    main()
