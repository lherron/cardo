#!/usr/bin/env python3
"""Black-box conformance for the Cardo protocol 3 Unix socket.

    wire_suite.py --target cardo|cardo-ui --socket PATH --workdir DIR [--class NAME]
    wire_suite.py --target live --socket PATH --workdir DIR [--class NAME]
    wire_suite.py --profile PATH --socket PATH --workdir DIR
    wire_suite.py ... --prove-red [--log-dir DIR]

A product may load its own file exporting Profile(workdir), or import grade
and supply its own profile and process lifecycle. The live target is a
read-only probe of a running kernel. See live.py for coverage.
--prove-red runs the corresponding breaks and requires a class assertion to
fail. The suite exits nonzero on a failed grade.
"""

import argparse
import importlib.util
import json
import os
import sys
import time
import traceback

import harness
import live
from harness import Red, check, wait_for

from wire_actions import held_answers, held_ops, idempotency, idempotent_ops
from wire_discovery import PROBE, _discover, client_write_ops, discovery, graph_available
from wire_fixture import HOST_BREAKS, Host, Run
from wire_graph import (
    atomicity,
    batch,
    generation,
    generic_types,
    node_verbs,
    persistence,
    revision,
)
from wire_ingest import INGEST_CHECKS, Ingest, ingest, up
from wire_keyed_targets import (
    KEYED_CLASSES,
    keyed_cascade,
    keyed_one_batch,
    keyed_relink,
    keyed_unknown_target,
)
from wire_ledger import cause, durable, subscriptions
from wire_product_profiles import (
    GenerationFixture,
    ServedLifecycle,
    ServedProductProfile,
    UiProfile,
    neutral_host,
)
from wire_profiles import CardoProfile, Profile
from wire_projections import bootstrapping, ingest_ledger, rebuild_live
from wire_read import check_history_refusal, history_refusal, query, replay
from wire_refusals import envelope, fence, refusal_detail, refusal_details_supported, refusal_shape
from wire_report import Held, HeldFixture, HostAssignment, KeyedCase, MissingHook, Plan, Report
from wire_resources import attachable_types, resources
from wire_restart import perf, restart
from wire_routing import owners, routing
from wire_seat_fixture import SEATS_DOC, SeatHost, _minutes, _seats
from wire_transport import ATTRIBUTION, PROTOCOL_MINOR, Stream, V, Vocab, Wire, break_proxy, use_bin_dir

REPO = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))


# Product runners register their own cells as module globals named in their
# Profile.CELLS before calling main().


CLASSES = [envelope, discovery, fence, revision, atomicity, persistence, generation]
# The classes that grade a client's fenced writes: N/A on a kernel whose
# discovery declares no client write op (`docs/cardo-wire-v3.md` §0).
CLIENT_WRITE_CLASSES = ["fence", "revision", "atomicity", "persistence", "refusal_detail"]
GRAPH_CLASSES = {"fence", "revision", "atomicity", "persistence", "query", "replay", "restart",
                 "durable", "subscriptions", "cause", "node_verbs", "refusal_detail", "resources",
                 "idempotency", "ingest", "ingest_ledger", "rebuild_live", "bootstrapping",
                 "keyed_one_batch", "keyed_unknown_target", "keyed_cascade", "keyed_relink", "perf", "batch",
                 "routing", "owners", "held_answers"}
# The class lists are ordered. Product profiles can extend EXTRA and CELLS.
SOCKET_CLASSES = [
    query, replay, restart, durable, subscriptions, cause, node_verbs,
    refusal_detail, resources, idempotency, ingest_ledger, rebuild_live,
    bootstrapping, *KEYED_CLASSES, perf, routing, owners, held_answers, batch,
]
# The earlier name, kept for product profiles that list classes by it (same list).
V2_CLASSES = SOCKET_CLASSES

RESTART_CLASSES = ["restart"]
DURABLE_CLASSES = [
    "durable", "subscriptions", "cause", "ingest_ledger", "rebuild_live",
    "bootstrapping", *(case.__name__ for case in KEYED_CLASSES),
]
GENERIC_CLASSES = ["node_verbs"]
ATTACH_CLASSES = ["resources"]
IDEMPOTENCY_CLASSES = ["idempotency"]
REDPROOF_HOST_CLASSES = ["perf"]

# The red leg proves these classes red in order (wire v3 §0).
RED_CLASSES = [
    "envelope", "fence", "revision", "atomicity", "persistence", "generation",
    "discovery", "query", "replay", "restart", "durable", "node_verbs",
    "refusal_detail", "resources", "idempotency", "subscriptions", "cause",
    "ingest_ledger", "rebuild_live", "bootstrapping", "perf", "routing",
    "owners", "held_answers", "batch",
]
# Overrides for a class whose break mode differs from its name, and for the
# assertion that must fail. A red class with several modes lists both per leg.
RED_BREAKS = {"ingest_ledger": "drop_cursor_write", "perf": "no_span", "held_answers": "held"}
RED_CLAIMS = {
    "ingest_ledger": "resumed, not reset",
    "cause": "answers a receipt whose cause is that object",
    "perf": "inspect calls are counted",
    "routing": "routing owner retirement:",
    "owners": "each owner answers its own graph",
    "held_answers": "the fast call answers before the held call",
}
RED_LEGS = {
    "replay": [("replay", ""),
               ("read_settlement_value", "a successful read's settlement carries no value")],
    "discovery": [("discovery", ""),
                  ("discovery_errors", "every observed refusal code is declared in discovery")],
    "rebuild_live": [("skip_sweep", "F2 main leg"), ("no_resync", "F2 deleted-unread leg"),
                     ("snapshot_pages", "F2 interleaving leg")],
    "bootstrapping": [("more_means_caught_up", "the flag clears once the cursor reaches the catch-up target")],
    "routing": [("routing", "routing owner retirement:"),
                ("unowned_detach", "routing detach: session.shutdown needs no owner")],
    "batch": [("batch_partial", "no call of a refused batch lands"),
              ("batch_blind", ("a later call sees what an earlier one left",
                               "the committed node carries the later call's patch"))],
}


def prove_red(args, profile, workdir):
    """Each RED_CLASSES class behind its break must go red on a class
    assertion. A crash is not red, and a proxy that never serves is a harness
    failure, never evidence."""
    # ingest is a profile extra (the reference host's own provider), red-proven
    # where the profile runs it.
    classes = RED_CLASSES + [name for name in getattr(profile, "EXTRA", []) if name == "ingest"]
    selected = [name for name in classes if not args.only or name in args.only]
    if profile.name != "cardo":
        selected = [name for name in selected if name not in ("routing", "owners")]
    wire = Wire(args.socket)
    try:
        if not graph_available(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in GRAPH_CLASSES]
        if not held_ops(Run(wire, profile, workdir)):
            selected = [name for name in selected if name != "held_answers"]
        readonly_batch = not client_write_ops(Run(wire, profile, workdir)) and not generic_types(Run(wire, profile, workdir))
        if not generic_types(Run(wire, profile, workdir)):  # N/A here, so nothing to prove red
            selected = [name for name in selected if name not in GENERIC_CLASSES]
        if profile.WIRE == 2 and not refusal_details_supported(Run(wire, profile, workdir)):
            selected = [name for name in selected if name != "refusal_detail"]
        if profile.WIRE == 2 and not client_write_ops(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in CLIENT_WRITE_CLASSES]
        if profile.WIRE == 2 and not attachable_types(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in ATTACH_CLASSES]
        if not profile.host_binary:
            selected = [name for name in selected if name not in RESTART_CLASSES]
        if not (profile.host_binary and profile.serves_ledger):
            selected = [name for name in selected if name not in DURABLE_CLASSES]
        if not profile.redproof_host:
            selected = [name for name in selected if name not in REDPROOF_HOST_CLASSES]
        if profile.WIRE == 2 and not idempotent_ops(Run(wire, profile, workdir)):
            selected = [name for name in selected if name not in IDEMPOTENCY_CLASSES]
        # A class the profile declares unavailable grades N/A, so it has
        # nothing to prove red either.
        selected = [name for name in selected if not profile.unavailable(name)]
    finally:
        wire.sock.close()
    # Each (class, break, claim): one per break, several for a class with legs.
    proofs = []
    for name in selected:
        legs = RED_LEGS.get(name) or [(RED_BREAKS.get(name, name), RED_CLAIMS.get(name, ""))]
        if name == "batch" and readonly_batch:
            legs = [("batch_readonly", "an ingest-only batch refusal: details.violations")]
        proofs.extend((name, mode, claim, len(legs) > 1) for mode, claim in legs)

    def prove(slot, proof):
        """One proof on one host; answers True red, False not red, None harness."""
        socket_path, slot_profile, slot_workdir = slot
        name, mode, claim, several = proof
        # Beside the host socket: short, under the AF_UNIX path limit.
        listen = os.path.join(os.path.dirname(os.path.realpath(socket_path)), f"red-{name}.sock")
        proxy = break_proxy(listen, socket_path, mode, slot_profile.write_op)
        if proxy is None:
            print(f"HARNESS {args.target} {name}: break_proxy --mode {mode} did not serve", flush=True)
            return None
        try:
            wire = Wire(listen)
            try:
                # A class that serves its own host puts the break in front of
                # that host instead (Run.front).
                globals()[name](Run(wire, slot_profile, slot_workdir, listen, args.artifact_dir, break_mode=mode))
                failure, went_red = None, False
            except Red as red:
                failure = str(red)
                claims = (claim,) if isinstance(claim, str) else claim
                went_red = any(expected in failure for expected in claims)
            except Exception:  # a crash under the break is not the class going red
                failure, went_red = traceback.format_exc(limit=3).strip(), False
            finally:
                wire.sock.close()
        finally:
            proxy.kill()
            proxy.wait()
            if os.path.exists(listen):
                os.unlink(listen)
        if went_red:
            print(f"RED   {args.target} {name} under break --mode {mode} (as required)", flush=True)
        else:
            print(f"NOT RED {args.target} {name} under --mode {mode}: {failure or 'the class held'}", flush=True)
        os.makedirs(args.log_dir, exist_ok=True)
        log = f"{name}.{mode}.red.log" if several else f"{name}.red.log"
        with open(os.path.join(args.log_dir, log), "w") as handle:
            handle.write(json.dumps({
                "class": name, "break_mode": mode, "went_red": went_red, "claim": claim,
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "failure": failure,
            }, indent=2) + "\n")
        return went_red

    outcomes = harness.run_jobs(scheduled(proofs, lambda proof: proof[0]), slots(args, profile, workdir), prove)
    if None in outcomes:
        return 1
    failures = outcomes.count(False)
    print(f"{args.target}: {len(proofs) - failures}/{len(proofs)} went red under their break")
    return 1 if failures else 0


# The classes that take longest, longest first. A scheduling hint only: the
# jobs on several hosts start with these so none of them starts last.
LONGEST = ["subscriptions", "bootstrapping", "ingest", "rebuild_live", "held_answers", "query",
           "idempotency", "routing", "replay", "ingest_ledger", "durable"]


def scheduled(jobs, name_of):
    """jobs, the LONGEST classes first, otherwise in their listed order."""
    rank = {name: index for index, name in enumerate(LONGEST)}
    return sorted(jobs, key=lambda job: rank.get(name_of(job), len(LONGEST)))


def slots(args, profile, workdir):
    """One (socket, profile, workdir) per --socket: each served host's
    classes run one at a time on their own profile and workdir. The first
    host keeps the suite's workdir and profile."""
    if len(args.sockets) == 1:
        return [(args.sockets[0], profile, workdir)]
    answer = []
    for index, path in enumerate(args.sockets):
        directory = os.path.join(workdir, f"h{index}")
        os.makedirs(directory, exist_ok=True)
        answer.append((path, type(profile)(directory), directory))
    return answer


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subject = parser.add_mutually_exclusive_group(required=True)
    subject.add_argument("--target", choices=["cardo", "cardo-ui", "live"])
    subject.add_argument("--profile", help="Python file exporting Profile(workdir)")
    parser.add_argument("--socket", dest="sockets", action="append", default=[],
                        help="the host's socket; repeat it "
                             "to grade across several hosts of one build and flags, each socket in its own "
                             "directory: each host runs its share of the classes one at a time")
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--bin-dir",
                        help="holds the hosts the suite starts itself (cardo-proof, cardo-ui and, for "
                             "--prove-red, cardo-proof-redproof): this checkout's target/debug unless given, "
                             "~/.cargo/bin for the installed ones")
    parser.add_argument("--artifact-dir", default=os.path.join(REPO, "var", "ingest-e2e"),
                        help="where the ingest class writes its <timestamp>.json")
    parser.add_argument("--class", dest="only", action="append", help="run only this class or cell (repeatable)")
    parser.add_argument("--prove-red", action="store_true", help="run each RED_CLASSES class under its break; expect red")
    parser.add_argument("--log-dir", default=os.path.join(REPO, "var", "wire-red"),
                        help="with --prove-red: where <class>.red.log goes")
    parser.add_argument("--protocol", type=int, choices=[3], default=3,
                        help="wire protocol (3)")
    args = parser.parse_args()
    args.socket = args.sockets[0] if args.sockets else None
    if args.bin_dir:
        use_bin_dir(args.bin_dir)
    if len({os.path.dirname(os.path.realpath(path)) for path in args.sockets}) < len(args.sockets):
        parser.error("each --socket needs its own directory (the red leg's break proxies listen beside it)")
    os.makedirs(args.workdir, exist_ok=True)
    workdir = os.path.realpath(args.workdir)
    if args.target == "live":
        if args.prove_red:
            parser.error("the live read-only suite has no scratch mutation/break fixture")
        if len(args.sockets) != 1:
            parser.error("--target live grades one kernel: pass one --socket PATH")
        return live.grade(args)
    if not args.socket:
        parser.error("a served profile needs --socket")
    if args.profile:
        path = os.path.realpath(args.profile)
        sys.path.insert(0, os.path.dirname(path))
        spec = importlib.util.spec_from_file_location("cardo_product_profile", path)
        if spec is None or spec.loader is None:
            parser.error("--profile must name a Python module")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        profile = module.Profile(workdir)
        args.target = profile.name
    else:
        profile = {"cardo": CardoProfile, "cardo-ui": UiProfile}[args.target](workdir)
    if args.prove_red:
        return prove_red(args, profile, workdir)
    return grade(args, profile, workdir)


def _not_applicable(args, name, profile, has_graph, writes, generic, attachable, refusal_details, idempotent, held):
    """The legacy N/A line for a class this target cannot grade, or None."""
    if name in GRAPH_CLASSES and not has_graph:
        return f"N/A   {args.target} {name}: discovery declares no graph, node type or ingest operation"
    if name == "held_answers" and not held:
        return f"N/A {args.target} held_answers: no operation declares holds"
    if name in CLIENT_WRITE_CLASSES and not writes:
        return f"N/A   {args.target} {name}: no client write op declared"
    if name == "refusal_detail" and not refusal_details:
        return f"N/A   {args.target} {name}: no schema_refused/edit_refused vocabulary declared"
    if name in GENERIC_CLASSES and not generic:
        return f"N/A   {args.target} {name}: no edits: generic node type declared"
    if name in ATTACH_CLASSES and not attachable:
        return f"N/A   {args.target} {name}: no attachable node type declared"
    if name in IDEMPOTENCY_CLASSES and not idempotent:
        return f"N/A   {args.target} {name}: no operation declares idempotency"
    if name in DURABLE_CLASSES and not (profile.host_binary and profile.serves_ledger):
        return f"N/A   {args.target} {name}: the suite serves no ledger source for this target"
    if name == "routing" and profile.name != "cardo":
        return f"N/A   {args.target} {name}: no two-owner routing fixture"
    if name == "owners" and profile.name != "cardo":
        return f"N/A   {args.target} {name}: no two-owner routing fixture"
    if name in RESTART_CLASSES and not profile.host_binary:
        return f"N/A   {args.target} {name}: the suite starts no host for this target"
    if profile.unavailable(name):
        return f"N/A   {args.target} {name}: {profile.unavailable(name)}"
    return None


def _contract(catalog):
    """The held and keyed declarations a labelled host must share with
    normal discovery (descriptions and examples aside)."""
    return {op["name"]: {key: value for key, value in op.items() if key not in ("description", "examples")}
            for op in catalog["operations"]
            if op.get("provider") != "cardo" and (op.get("holds") is not False or op.get("idempotency"))}


def grade(args, profile, workdir, report=None):
    """Grades the target; answers the exit status. A caller-owned Report
    receives the structured grade, and then incomplete required coverage is
    nonzero too; without one, a focused --class run keeps its meaning."""
    explicit = report is not None
    report = report if explicit else Report()
    report.target = args.target
    report.host("graded", socket=args.socket, normal_release=True)
    Wire.observed_refusals.clear()
    Wire.refusal_examples.clear()
    classes = CLASSES + (SOCKET_CLASSES if profile.WIRE == 2 else [])
    checks = [(f.__name__, f) for f in classes] + [(name, globals()[name]) for name in profile.EXTRA + profile.CELLS]
    checks.append(("refusal_shape", refusal_shape))
    # Discovery grades last, including profile extras and cells.
    checks = [row for row in checks if row[0] != "discovery"] + [("discovery", discovery)]
    try:
        return _grade(args, profile, workdir, report, explicit, checks)
    except Exception as error:
        # Setup or discovery outside any class: a red entry before the nonzero
        # exit. Without a caller's Report the exception escapes, as before.
        failure = str(error) if isinstance(error, Red) else traceback.format_exc(limit=3).strip()
        report.fail("grade", failure)
        if not explicit:
            raise
        print(f"RED   {args.target} grade: {failure}")
        return 1


def _grade(args, profile, workdir, report, explicit, checks):
    for path in args.sockets[1:]:
        wire = Wire(path)
        try:
            profile.setup(wire)
        finally:
            wire.sock.close()
    labelled = profile.hosts()
    for label, assignment in labelled.items():
        report.host(label, socket=assignment.socket, normal_release=False)
        wire = Wire(assignment.socket)
        try:
            profile.setup(wire)
        finally:
            wire.sock.close()
    wire = Wire(args.socket)
    try:
        has_graph = graph_available(Run(wire, profile, workdir))
        profile.setup(wire)
        # Derived from discovery, never declared by a profile (`docs/cardo-wire-v3.md` §0).
        writes = client_write_ops(Run(wire, profile, workdir)) if profile.WIRE == 2 else [profile.write_op]
        generic = generic_types(Run(wire, profile, workdir)) if profile.WIRE == 2 else []
        attachable = attachable_types(Run(wire, profile, workdir)) if profile.WIRE == 2 else []
        refusal_details = refusal_details_supported(Run(wire, profile, workdir)) if profile.WIRE == 2 else False
        idempotent = idempotent_ops(Run(wire, profile, workdir)) if profile.WIRE == 2 else {}
        held = held_ops(Run(wire, profile, workdir)) if profile.WIRE == 2 else []
        normal = _contract(_discover(Run(wire, profile, workdir))) if profile.CLASS_HOSTS else {}
    finally:
        wire.sock.close()
    red = na = 0
    runnable = []
    for name, run_check in checks:
        line = _not_applicable(args, name, profile, has_graph, writes, generic, attachable, refusal_details,
                               idempotent, held)
        if line is None:
            report.require(name)
        if args.only and name not in args.only:
            continue
        if line:
            na += 1
            print(line)
            report.outcome(name, "n/a", "graded", line)
            continue
        runnable.append((name, run_check))

    def assignment(name):
        """The labelled host a class is assigned to, or a reason it cannot run there."""
        label = profile.CLASS_HOSTS.get(name)
        if label is None:
            return "graded", None
        if label not in labelled:
            return label, f"no host assigned for label {label!r}"
        try:
            wire = Wire(labelled[label].socket)
            try:
                there = _contract(_discover(Run(wire, profile, workdir, host=label)))
            finally:
                wire.sock.close()
        except Exception as error:
            return label, f"the labelled host {label!r} could not be discovered: {error}"
        different = sorted(op for op in normal if there.get(op) != normal[op])
        if different:
            return label, (f"the labelled host {label!r} declares {different} differently from normal discovery: "
                           f"{json.dumps({op: [normal[op], there.get(op)] for op in different}, default=str)[:900]}")
        return label, None

    def run_one(slot, row):
        """One class on one host; answers True when it went red."""
        (socket_path, slot_profile, slot_workdir, label), (name, run_check) = slot, row
        suffix = "" if label == "graded" else f" [host {label}]"
        wire = Wire(socket_path)
        try:
            run_check(Run(wire, slot_profile, slot_workdir, socket_path, args.artifact_dir, report=report, host=label))
            print(f"GREEN {args.target} {name}{suffix}")
            report.outcome(name, "green", label)
            return False
        except Red as failure:
            print(f"RED   {args.target} {name}{suffix}: {failure}")
            report.outcome(name, "red", label, str(failure))
        except Exception:  # a crash in the suite or a malformed answer is red too
            failure = traceback.format_exc(limit=3).strip()
            print(f"RED   {args.target} {name}{suffix}: {failure}")
            report.outcome(name, "red", label, failure)
        finally:
            wire.sock.close()
        return True

    # Discovery grades last, once every other class has run on every host:
    # it checks each refusal any of them observed is declared.
    last = [row for row in runnable if row[0] in ("discovery", "refusal_shape")]
    graded, assigned = [], {}
    for row in runnable:
        if row in last:
            continue
        label, refusal = assignment(row[0])
        if refusal is not None:
            red += 1
            print(f"RED   {args.target} {row[0]} [host {label}]: {refusal}")
            report.outcome(row[0], "red", label, refusal)
            report.record({"class": row[0], "row": "assignment", "attribution": "product", "operation": None,
                           "kind": None, "host": label, "status": "red", "claim": "the class's labelled host",
                           "failure": refusal, "observed": {}})
        elif label == "graded":
            graded.append(row)
        else:
            assigned.setdefault(label, []).append(row)
    graded_slots = [(path, slot_profile, slot_workdir, "graded")
                    for path, slot_profile, slot_workdir in slots(args, profile, workdir)]
    red += sum(harness.run_jobs(scheduled(graded, lambda row: row[0]), graded_slots, run_one))
    for label, rows in assigned.items():
        red += sum(harness.run_jobs(scheduled(rows, lambda row: row[0]),
                                    [(labelled[label].socket, profile, workdir, label)], run_one))
    red += sum(harness.run_jobs(last, [(args.socket, profile, workdir, "graded")], run_one))
    ran = sum(1 for name, _ in checks if not args.only or name in args.only) - na
    print(f"{args.target}: {ran - red}/{ran} green" + (f", {na} n/a" if na else ""))
    if not explicit:
        return 1 if red else 0
    verdict = report.as_dict()
    print(f"REPORT {args.target}: complete={verdict['complete']} aggregate_pass={verdict['aggregate_pass']} "
          f"normal_release_pass={verdict['normal_release_pass']}")
    return 1 if red or not verdict["complete"] else 0


if __name__ == "__main__":
    sys.modules["wire_suite"] = sys.modules[__name__]
    sys.exit(main())
