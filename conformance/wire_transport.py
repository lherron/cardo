import copy
import json
import os
import socket
import subprocess
import sys
import threading
import time

from harness import check
import harness
from attribution import identify


ATTRIBUTION = identify("cardo-wire-suite", "cardo-wire-suite")


PROTOCOL_MINOR = 14

class Vocab:
    """Protocol 3 spellings used by the suite and its product profiles."""

    OPS = ("open", "close", "save", "inspect", "query", "undo", "redo")
    CODES = {"document_unknown": "graph_unknown", "document_open": "graph_open",
             "document_id_mismatch": "graph_name_mismatch", "document_mismatch": "graph_mismatch",
             "document_id_required": "graph_required", "cross_document_batch": "cross_graph_batch",
             "document_not_open": "graph_not_open"}
    KINDS = {"document.opened": "graph.opened", "document.closed": "graph.closed",
             "document.replaced": "graph.replaced", "document.bootstrapping": "graph.bootstrapping"}

    protocol = 3
    v3 = True
    G = DOC = "graph"
    GS = "graphs"
    WHOLE = "whole_graph"
    READBACK = "readback"

    def set(self, protocol):
        if protocol != 3:
            raise ValueError("the suite grades protocol 3")

    def op(self, name):
        family, _, verb = name.partition(".")
        return f"graph.{verb}" if family == "document" and verb in self.OPS else name

    def code(self, code):
        return self.CODES.get(code, code)

    def kind(self, kind):
        return self.KINDS.get(kind, kind)

    def host_flags(self, argv):
        """What a host the suite serves needs to speak this protocol. A
        protocol 3 host is a cardo-app App: cardo-proof selects it with
        --protocol 3, and each gets a root of its own beside its socket
        (T-13538)."""
        flags = ["--protocol", "3"] if "serve" in argv else []
        socket_path = argv[argv.index("--socket") + 1]
        return flags + ["--root", os.path.join(os.path.dirname(socket_path), "root")]


V = Vocab()


class Wire(harness.Wire):
    attribution = ATTRIBUTION
    refusal_examples = []
    refusal_lock = threading.Lock()

    @classmethod
    def observe(cls, response):
        super().observe(response)
        if isinstance(response, dict) and response.get("ok") is False:
            with Wire.refusal_lock:
                Wire.refusal_examples.append(copy.deepcopy(response.get("error")))
        return response

    def __init__(self, path, timeout=60, owner=None):
        super().__init__(path, timeout)
        # Protocol 3 names the owner on every request (wire v3 §owners).
        self.owner = owner
        self.graph_modes = {}

    def call(self, op, args=None):
        response = super().call(op, args)
        if op == "graph.open" and response.get("ok"):
            self.graph_modes[(args or {}).get("graph")] = dict(args or {})
        return response

    def line(self, text):
        if self.owner is not None:
            try:
                value = json.loads(text)
            except ValueError:
                value = None
            if isinstance(value, dict) and "owner" not in value:
                text = json.dumps({**value, "owner": self.owner})
        return super().line(text)


def _violations(error, claim):
    violations = (error.get("details") or {}).get("violations")
    check(isinstance(violations, list) and violations
          and all(isinstance(v, dict) and isinstance(v.get("path"), str) and isinstance(v.get("rule"), str)
                  and isinstance(v.get("message"), str) and v["message"] for v in violations),
          f"{claim}: details.violations lists {{path, rule, message}}", error)
    # Protocol 3: every violation is {path, rule, message, fix}, fix one
    # sentence saying what to send instead ("" only from a provider).
    check(all(set(v) == {"path", "rule", "message", "fix"} and isinstance(v["fix"], str) for v in violations),
          f"{claim}: every violation is exactly {{path, rule, message, fix}} with a string fix", error)
    return violations


def _detail_payload(error):
    """Protocol 3 adds mandatory refusal diagnostics beside operation evidence."""
    details = error.get("details") or {}
    return {k: v for k, v in details.items() if k != "violations"}


def _held(run, op, args):
    """Sends `op` on its own connection without waiting; join() answers the reply."""
    answer = {}

    def send():
        wire = Wire(run.socket_path)
        try:
            answer["response"] = wire.call(op, args)
        finally:
            wire.sock.close()
    thread = threading.Thread(target=send)
    thread.start()

    def join():
        thread.join(timeout=30)
        check("response" in answer, f"the held {op} call answered", args)
        return answer["response"]
    return join


class Stream:
    """An events.subscribe connection. A thread drains it, stamping each line
    with its arrival time, unless it is opened stopped."""

    def __init__(self, path, args=None, read=True, op="events.subscribe", owner=None):
        # Protocol 3 names the owner on the subscribe itself (wire v3).
        self.wire = Wire(path, owner=owner)
        self.response = self.wire.call(op, args or {})
        self.wire.sock.settimeout(None)
        self.events, self.closed = [], False
        self.thread = None
        if read:
            self.start()

    def start(self):
        def drain():
            try:
                for text in self.wire.file:
                    self.events.append((now_ms(), Wire.observe(json.loads(text))))
            except (OSError, ValueError):
                pass
            self.closed = True
        if self.thread is not None:
            raise RuntimeError("stream drain already started")
        self.thread = threading.Thread(target=drain, daemon=True)
        self.thread.start()

    def diffs(self):
        return [line["diff"] for _, line in self.events if "diff" in line]

    def of(self, kind):
        return [(at, line["event"]) for at, line in self.events if line.get("event", {}).get("kind") == kind]

    def close(self):
        # makefile and the reader both retain the descriptor. Shutdown wakes
        # a blocked drain before close waits for its file lock.
        try:
            self.wire.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.wire.file.close()
        self.wire.sock.close()
        if self.thread is not None:
            self.thread.join(timeout=5)
            if self.thread.is_alive():
                raise RuntimeError("stream drain did not stop after shutdown")
        self.closed = True


def now_ms():
    return time.time() * 1000.0


def break_proxy(listen, upstream, mode, write_op):
    """break_proxy.py --mode <mode> in front of `upstream`, serving on
    `listen`; None when it never prints its ready line."""
    proxy = subprocess.Popen(
        [sys.executable, os.path.join(repo_root(), "conformance", "break_proxy.py"), "--listen", listen,
         "--upstream", upstream, "--mode", mode, "--write-op", write_op],
        stdout=subprocess.PIPE, text=True)
    if '"serving"' in (proxy.stdout.readline() or ""):
        return proxy
    proxy.kill()
    proxy.wait()
    return None


def repo_root():
    # Embedded profiles can point the suite at their own Cardo checkout.
    from wire_suite import REPO
    return REPO


# Where the hosts the suite starts for itself come from: wire_suite.py
# --bin-dir. None is this checkout's target/debug.
_bin_dir = None


def use_bin_dir(path):
    global _bin_dir
    _bin_dir = os.path.abspath(path)


def reference_binary(name):
    """The host binary `name`, which must exist. An absolute name is itself."""
    binary = os.path.join(_bin_dir or os.path.join(repo_root(), "target", "debug"), name)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it, or name the directory that holds it with --bin-dir")
    return binary
