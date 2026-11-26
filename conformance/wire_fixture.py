import contextlib
import itertools
import os
import subprocess

from harness import check
from wire_report import Report
from wire_transport import V, break_proxy


def _evidence(directory, stem):
    """A class's evidence file <stem>.json, opened exclusively: legs graded at
    once can stamp the same second, and neither overwrites the other's (the
    later one takes <stem>-2.json)."""
    os.makedirs(directory, exist_ok=True)
    for n in itertools.count(1):
        try:
            return open(os.path.join(directory, f"{stem}.json" if n == 1 else f"{stem}-{n}.json"), "x")
        except FileExistsError:
            continue


# --- shared steps ------------------------------------------------------------------


DOCUMENTS = itertools.count(1)


class Run:
    def __init__(self, wire, profile, workdir, socket_path=None, artifact_dir=None, break_mode=None,
                 report=None, host="graded"):
        self.wire, self.p, self.workdir = wire, profile, workdir
        self.socket_path, self.artifact_dir = socket_path, artifact_dir
        # The grade's evidence collector (a private one when omitted) and the
        # label of the host this run talks to.
        self.report = report if report is not None else Report(echo=False)
        self.host = host
        # Under --prove-red, the break a class that serves its own host puts
        # in front of it (front below).
        self.break_mode = break_mode
        self.count = 0

    @contextlib.contextmanager
    def front(self, upstream):
        """The socket a class that serves its own host talks to: the host's,
        or under --prove-red its break_proxy in front of it. The proxy dials
        the host per connection, so it survives a host restart."""
        if not self.break_mode:
            yield upstream
            return
        listen = os.path.join(os.path.dirname(upstream), "red.sock")
        proxy = break_proxy(listen, upstream, self.break_mode, self.p.write_op)
        if proxy is None:
            raise RuntimeError(f"break_proxy --mode {self.break_mode} did not serve")
        try:
            yield listen
        finally:
            proxy.kill()
            proxy.wait()

    def doc(self, stem):
        self.count += 1
        # Numbered across Runs: a class's red legs share a host and a process.
        return self.p.open(self.wire, f"{self.p.name}-{stem}-{os.getpid()}-{next(DOCUMENTS)}")

    def state(self, doc):
        return self.p.inspect(self.wire, doc)

    def commit(self, doc, *node_ids):
        before = doc["revision"]
        response = self.p.write(self, doc, [self.p.new_edit(i) for i in node_ids])
        check(response.get("ok") is True, "a fenced write at the current revision commits", response)
        doc["revision"] = self.p.committed_revision(response)
        check(doc["revision"] == before + 1, "a commit advances the revision by exactly one",
              {"before": before, "after": doc["revision"]})
        return response

    def unchanged(self, doc, before, claim):
        after = self.state(doc)
        check(after == before, f"{claim}: nothing changed (session, revision, nodes)",
              {"before": [before[0], before[1], sorted(before[2])], "after": [after[0], after[1], sorted(after[2])]})

    def refused_write(self, doc, args, code, claim):
        before = self.state(doc)
        error = self.wire.refused(self.p.write_op, args, V.code(self.p.codes[code]), claim)
        self.unchanged(doc, before, claim)
        return error

    def path(self, name):
        return os.path.join(self.workdir, name)


def _history(p, doc, redo=False):
    op = {("cardo", False): V.op("document.undo"), ("cardo", True): V.op("document.redo"),
          ("arris", False): "history.undo", ("arris", True): "history.redo"}[(p.name == "arris" and "arris" or "cardo", redo)]
    return op, p.fenced(doc, {})


def _write(run, doc, edits, args=None):
    """A fenced write of `edits` that must commit; returns its response."""
    response = run.p.write(run, doc, edits, args)
    check(response.get("ok") is True, "the write commits", response)
    doc["revision"] = run.p.committed_revision(response)
    return response


def _at(payload, path):
    for part in path.split("."):
        payload = payload.get(part, {}) if isinstance(payload, dict) else {}
    return payload


class Host:
    """A kernel process the suite owns, on its own socket and state."""

    def __init__(self, argv, log, env=None, profile=None):
        argv = list(argv) + (profile.host_flags(argv) if profile else V.host_flags(argv))
        with open(log, "a") as stderr:
            start = stderr.tell()
            self.process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=stderr, text=True, env=env)
        ready = self.process.stdout.readline()
        if '"serving"' not in ready:
            self.stop()
            with open(log, errors="replace") as written:
                written.seek(start)
                said = written.read().strip()[-2000:]
            raise RuntimeError(f"{argv[0]} did not print its ready line: {ready!r}; "
                               f"exit {self.process.returncode}; stderr: {said or '(empty)'}")

    def kill(self):
        """SIGKILL: no shutdown runs, so only what each commit wrote survives."""
        self.process.kill()
        self.process.wait()

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


# Breaks a host carries only in its redproof build (cardo-proof's `redproof`
# feature, projections v1 §8): the class serves target/debug/<host>-redproof
# with CARDO_RUNTIME_BREAK and CARDO_PROOF_BREAK naming the mode, and
# break_proxy forwards unchanged. Every other mode is the proxy's own.
HOST_BREAKS = {"skip_sweep", "snapshot_pages", "more_means_caught_up", "no_span"}
