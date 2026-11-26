import os
import shutil
import tempfile

from harness import check
from harness import wait_for
from wire_discovery import NONE, READ, _discover, _named
from wire_fixture import HOST_BREAKS, Run
from wire_transport import Stream, V, Wire, _detail_payload, reference_binary


def _incarnation_leg(run, path, at_least=0):
    """One process's leg: commit to the scratch document until the cursor
    reaches `at_least`, then resync and resume at the resync's own
    incarnation. Answers the resync result."""
    leg = Run(Wire(path), run.p, run.workdir, path)
    try:
        doc = leg.doc("restart")
        for n in range(50):
            leg.commit(doc, f"k{n}")
            result = leg.wire.ok("resync")["result"]
            if result["cursor"] >= at_least:
                break
        check(isinstance(result.get("host_incarnation"), int),
              "resync carries host_incarnation", sorted(result))
        incarnation = result["host_incarnation"]
        stream = Stream(path, {"after": result["cursor"], "incarnation": incarnation})
        stream.close()
        check(stream.response.get("ok") is True
              and stream.response["result"].get("host_incarnation") == incarnation,
              "events.subscribe {after, incarnation} at the current incarnation resumes, "
              "and its reply carries that host_incarnation", stream.response)
        return result
    finally:
        leg.wire.sock.close()


def restart(run):
    """`docs/cardo-wire-v3.md` §12: a restarted kernel mints a new host_incarnation, and a
    resume naming the old one is refused lag although its cursor lies on the
    new process's ring."""
    binary = reference_binary(run.p.host_binary)
    if not os.path.exists(binary):
        raise RuntimeError(f"no {binary}: build it before the restart class")
    # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    work = tempfile.mkdtemp(prefix="cardo-restart.", dir="/tmp")
    host_socket = run.p.host_socket(work)
    argv = run.p.serve_argv(binary, host_socket, os.path.join(work, "state"))
    log = os.path.join(work, "host.log")
    try:
        with run.front(host_socket) as path:
            host = run.p.serve_host(argv, log)
            try:
                old = _incarnation_leg(run, path)
            finally:
                host.stop()
            host = run.p.serve_host(argv, log)
            try:
                new = _incarnation_leg(run, path, at_least=old["cursor"])
                check(new["host_incarnation"] != old["host_incarnation"],
                      "a restarted kernel mints a new host_incarnation", [old["host_incarnation"], new["host_incarnation"]])
                check(new["cursor"] >= old["cursor"],
                      "the old cursor lies on the new process's ring (the seq space restarted)",
                      [old["cursor"], new["cursor"]])
                wire = Wire(path)
                try:
                    stale = {"after": old["cursor"], "incarnation": old["host_incarnation"]}
                    error = wire.refused("events.subscribe", stale, "lag",
                                         "a resume that names the previous process's incarnation")
                    check(_detail_payload(error) == dict(stale, current_incarnation=new["host_incarnation"]),
                          "the incarnation lag names after, incarnation and current_incarnation", error)
                    resumed = wire.call("events.subscribe", {"after": old["cursor"],
                                                             "incarnation": new["host_incarnation"]})
                    check(resumed.get("ok") is True,
                          "the same connection resumes the same cursor at the current incarnation "
                          "(reusable, and only the incarnation refused it)", resumed)
                finally:
                    wire.sock.close()
                wire = Wire(path)
                try:
                    wire.refused("events.subscribe", {"incarnation": new["host_incarnation"]}, "invalid_argument",
                                 "an incarnation without after")
                finally:
                    wire.sock.close()
            finally:
                host.stop()
    finally:
        shutil.rmtree(work, ignore_errors=True)


# --- perf (`docs/cardo-wire-v3.md` §27) ------------------------------------------------------------

PERF_INSPECTS = 5


def _perf(path, claim):
    """One perf.snapshot on a fresh connection, which then closes."""
    wire = Wire(path)
    try:
        result = wire.ok("perf.snapshot")["result"]
    finally:
        wire.sock.close()
    check(isinstance(result, dict) and {"taken_at_ms", "uptime_ms", "process", "spans", "ticks"} <= set(result)
          and isinstance(result["process"], dict) and isinstance(result["spans"], dict),
          f"{claim} is {{taken_at_ms, uptime_ms, process, spans, ticks}}",
          sorted(result) if isinstance(result, dict) else result)
    for name, span in result["spans"].items():
        check({"count", "total_us", "max_us"} <= set(span) and span["max_us"] <= span["total_us"],
              f"{claim}: span {name} includes {{count, total_us, max_us}} with max_us <= total_us", span)
        if "cpu_total_us" in span or "cpu_max_us" in span:
            check(0 <= span.get("cpu_max_us", -1) <= span.get("cpu_total_us", -1),
                  f"{claim}: span {name} has paired cumulative CPU fields", span)
    return result


def _perf_leg(run, path):
    """Snapshot A on R1; S subscribed to the class's document; one write and
    PERF_INSPECTS inspects on W; snapshot B on a fresh R2. Answers (A, B).
    W writes first and inspects after S has the write's event, then makes one
    more call: each span lands after its reply line is written, so a later
    reply on the same connection is what puts the last inspect's span in B."""
    w = Run(Wire(path), run.p, run.workdir, path)
    stream = None
    try:
        doc = w.doc("perf")
        a = _perf(path, "snapshot A")
        stream = Stream(path, {V.GS: [doc["id"]], "kinds": ["receipt"]})
        check(stream.response.get("ok") is True, "S subscribes to the class's document", stream.response)
        w.commit(doc, "perf-1")
        wait_for(lambda: stream.of("receipt"), 15, "S receives the write's event", lambda: stream.events[-3:])
        for _ in range(PERF_INSPECTS):
            w.wire.ok(V.op("document.inspect"), {V.G: doc["id"]})
        w.wire.ok(run.p.discover_op)
        b = _perf(path, "snapshot B")
        return a, b
    finally:
        if stream is not None:
            stream.close()
        w.wire.sock.close()


def perf(run):
    """`docs/cardo-wire-v3.md` §27: a kernel's perf.snapshot counts every promised span
    process-wide (a fresh connection reads what the others did), never
    resets, and is discovered as a read with no document."""
    p = run.p
    operation = _named(_discover(run)["operations"]).get("perf.snapshot")
    check(operation is not None and (operation.get("fences_on"), operation.get("effect")) == (NONE, READ)
          and not (operation.get("input") or {}).get("fields"),
          "registry.discover lists perf.snapshot as a read with no document and no input fields", operation)
    if run.break_mode not in HOST_BREAKS:
        a, b = _perf_leg(run, run.socket_path)
    else:
        binary = reference_binary(p.host_binary + "-redproof")
        if not os.path.exists(binary):
            raise RuntimeError(f"no {binary}: build it before proving perf red")
        # Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
        work = tempfile.mkdtemp(prefix="cardo-perf.", dir="/tmp")
        host_socket = os.path.join(work, "host.sock")
        env = dict(os.environ, CARDO_RUNTIME_BREAK=run.break_mode, CARDO_PROOF_BREAK=run.break_mode)
        host = None
        try:
            host = run.p.serve_host(p.serve_argv(binary, host_socket, os.path.join(work, "state")),
                        os.path.join(work, "host.log"), env)
            with run.front(host_socket) as path:
                a, b = _perf_leg(run, path)
        finally:
            if host is not None:
                host.stop()
            shutil.rmtree(work, ignore_errors=True)

    def count(snapshot, name):
        return snapshot["spans"].get(name, {}).get("count", 0)  # a span missing counts as 0

    def grew(name, by, claim):
        check(count(b, name) >= count(a, name) + by, claim,
              {"span": name, "a": a["spans"].get(name), "b": b["spans"].get(name), "at_least": by})

    grew("op." + V.op("document.inspect"), PERF_INSPECTS, "inspect calls are counted")
    grew("commit", 1, "the write's commit is counted")
    grew("subscription.deliver", 1, "the write's delivery to S is counted")
    grew("op.perf.snapshot", 1, "snapshot A is counted")
    check(b["process"].get("cpu_ms", -1) >= a["process"].get("cpu_ms", 0) >= 0,
          "process.cpu_ms never falls", {"a": a["process"], "b": b["process"]})
    check(b["uptime_ms"] > a["uptime_ms"], "uptime_ms grows", {"a": a["uptime_ms"], "b": b["uptime_ms"]})
