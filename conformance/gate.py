#!/usr/bin/env python3
"""`just conformance`'s suite stage: every leg at once (T-13549).

    gate.py --bin-dir target/debug --work DIR --wire-red-logs DIR --red-logs DIR --program-red-logs DIR

The legs share nothing: each wire leg grades its own served hosts (a green
leg and its red leg no longer share one), each on its own socket in its own
directory, and the agent and program suites serve their own. A cardo wire leg
spreads its classes over several hosts of the same build and flags
(wire_suite.py --socket, repeated); a host still runs one class at a time.
Each leg's output prints whole when it ends, headed by its wall time; the
exit status is red if any leg is.
"""

import argparse
import os
import socket
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# Hosts per cardo wire leg. The red legs carry about twice the green ones'
# class time (measured in T-13549's timing-before.md).
GREEN_HOSTS, RED_HOSTS = 3, 4


def connectable(path):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        try:
            probe.connect(path)
            return True
        except OSError:
            return False


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", required=True, help="holds cardo-proof, cardo-ui, cardo-ui-p2 and cardo-proof-redproof")
    parser.add_argument("--work", required=True, help="an empty scratch directory, short (AF_UNIX path limit)")
    parser.add_argument("--wire-red-logs", required=True)
    parser.add_argument("--red-logs", required=True)
    parser.add_argument("--program-red-logs", required=True)
    args = parser.parse_args()
    proof = os.path.join(args.bin_dir, "cardo-proof")
    ui = os.path.join(args.bin_dir, "cardo-ui")
    ui_p2 = os.path.join(args.bin_dir, "cardo-ui-p2")
    hosts = []

    def serve(short, count, argv, protocol):
        """count hosts for one leg, each in its own directory; answers their sockets.
        A protocol 3 host is a cardo-app App with its own --root (T-13538)."""
        sockets = []
        for index in range(count):
            directory = os.path.join(args.work, f"{short}{index}")
            os.makedirs(directory)
            path = os.path.join(directory, "host.sock")
            head = 2 if argv[1:2] == ["serve"] else 1
            flags = ["--state", os.path.join(directory, "state")] if argv[0] == ui_p2 else []
            flags += ["--root", os.path.join(directory, "root")] if protocol == 3 else []
            with open(os.path.join(directory, "serve.log"), "w") as log:
                hosts.append(subprocess.Popen([*argv[:head], "--socket", path, *flags, *argv[head:]],
                                              stdout=log, stderr=subprocess.STDOUT))
            sockets.append(path)
        return sockets

    def wire(leg, target, protocol, count, red_logs=None):
        # Directories stay short: the classes that serve their own hosts put
        # sockets several levels below the workdir (AF_UNIX path limit).
        short = f"{protocol}{target[-2:]}" + ("r" if red_logs else "")  # 2do, 3uir, ...
        if target == "cardo":
            argv = [proof, "serve", "--routed"] + (["--protocol", "3"] if protocol == 3 else [])
        else:
            argv = [ui] if protocol == 3 else [ui_p2, "serve"]
        sockets = serve(short, count, argv, protocol)
        command = [sys.executable, os.path.join(HERE, "wire_suite.py"), "--target", target]
        command += ["--protocol", "3"] if protocol == 3 else []
        for path in sockets:
            command += ["--socket", path]
        command += ["--workdir", os.path.join(args.work, short)]
        if red_logs:
            command += ["--prove-red", "--log-dir", red_logs]
        return leg, command, sockets

    def discovery(leg, target, red_logs=None):
        """discovery_suite.py (wire v3 §4.1 to §4.3) on a protocol 3 host of its own."""
        short = f"d{target[-2:]}" + ("r" if red_logs else "")  # ddo, duir
        argv = [proof, "serve", "--protocol", "3"] if target == "cardo" else [ui]
        sockets = serve(short, 1, argv, 3)
        command = [sys.executable, os.path.join(HERE, "discovery_suite.py"), "--target", target,
                   "--socket", sockets[0], "--workdir", os.path.join(args.work, short)]
        if red_logs:
            command += ["--prove-red", "--log-dir", os.path.join(red_logs, target)]
        return leg, command, sockets

    red = args.wire_red_logs
    legs = [
        wire("v2-cardo", "cardo", 2, GREEN_HOSTS),
        wire("v2-cardo-red", "cardo", 2, RED_HOSTS, red),
        wire("v2-ui", "cardo-ui", 2, 1),
        wire("v2-ui-red", "cardo-ui", 2, 1, os.path.join(red, "cardo-ui")),
        wire("v3-cardo", "cardo", 3, GREEN_HOSTS),
        wire("v3-cardo-red", "cardo", 3, RED_HOSTS, os.path.join(red, "v3")),
        wire("v3-ui", "cardo-ui", 3, 1),
        wire("v3-ui-red", "cardo-ui", 3, 1, os.path.join(red, "v3", "cardo-ui")),
        discovery("v3-disc", "cardo"),
        discovery("v3-disc-red", "cardo", os.path.join(red, "v3", "discovery")),
        discovery("v3-disc-ui", "cardo-ui"),
        discovery("v3-disc-ui-red", "cardo-ui", os.path.join(red, "v3", "discovery")),
    ]
    agent = [sys.executable, os.path.join(HERE, "agent_effect_suite.py"), "--binary", proof]
    legs += [
        ("migrations", [sys.executable, os.path.join(HERE, "migration_suite.py"), "--binary", proof,
                     "--workdir", os.path.join(args.work, "mg"), "--prove-red",
                     "--log-dir", os.path.join(red, "migrations")], []),
        ("derived", [sys.executable, os.path.join(HERE, "derived_suite.py"), "--binary", proof,
                     "--prove-red", "--log-dir", os.path.join(red, "derived")], []),
        ("reload", [sys.executable, os.path.join(HERE, "reload_suite.py"), "--binary", proof,
                    "--workdir", os.path.join(args.work, "rl"), "--prove-red",
                    "--log-dir", os.path.join(red, "reload")], []),
        ("agent", agent + ["--workdir", os.path.join(args.work, "agent")], []),
        ("agent-red", agent + ["--workdir", os.path.join(args.work, "agent-red"),
                               "--prove-red", "--log-dir", args.red_logs], []),
        ("program", [sys.executable, os.path.join(HERE, "program_suite.py"), "--binary", proof,
                     "--workdir", os.path.join(args.work, "programs"),
                     "--prove-red", "--log-dir", args.program_red_logs], []),
    ]
    legs += [("durable-idempotency", [sys.executable, os.path.join(HERE, "store_suite.py"),
        "--binary", proof, "--red-binary", os.path.join(args.bin_dir, "cardo-proof-redproof"),
        "--workdir", os.path.join(args.work, "store"), "--log-dir", os.path.join(red, "store")], [])]
    legs += [("long-operations", [sys.executable, os.path.join(HERE, "long_suite.py"),
        "--binary", proof, "--red-binary", os.path.join(args.bin_dir, "cardo-proof-redproof"),
        "--workdir", os.path.join(args.work, "long"), "--log-dir", os.path.join(red, "long")], [])]
    legs += [("directory-ledgers", [sys.executable, os.path.join(HERE, "ledger_suite.py"),
        "--binary", proof, "--red-binary", os.path.join(args.bin_dir, "cardo-proof-redproof"),
        "--workdir", os.path.join(args.work, "ledg"), "--log-dir", os.path.join(red, "ledgers")], [])]
    legs += [("caller-context", [sys.executable, os.path.join(HERE, "caller_context.py"),
        "--binary", proof, "--red-binary", os.path.join(args.bin_dir, "cardo-proof-redproof"),
        "--workdir", os.path.join(args.work, "caller"), "--log-dir", os.path.join(red, "caller")], [])]
    legs += [("embed", [sys.executable, os.path.join(HERE, "embed_suite.py"),
        "--binary", proof, "--cli", os.path.join(args.bin_dir, "cardo"),
        "--workdir", os.path.join(args.work, "emb"), "--prove-red", "--log-dir", os.path.join(red, "embed")], [])]
    code_mode = [sys.executable, os.path.join(HERE, "code_mode_suite.py"),
                 "--bin-dir", args.bin_dir, "--package",
                 os.environ.get("CARDO_PROOF_PACKAGE_DIR", os.path.join(HERE, "../crates/cardo-execution/python"))]
    legs += [("code-mode", code_mode, []),
             ("code-mode-red", code_mode + ["--prove-red"], [])]

    legs += [("joints", [sys.executable, os.path.join(HERE, "joints_suite.py"),
        "--bin-dir", args.bin_dir, "--package", os.environ.get("CARDO_PROOF_PACKAGE_DIR", os.path.join(HERE, "../crates/cardo-execution/python")),
        "--prove-red", "--log-dir", os.path.join(red, "joints")], [])]
    status = 0
    try:
        deadline = time.monotonic() + 20
        waiting = [path for _, _, sockets in legs for path in sockets]
        while waiting and time.monotonic() < deadline:
            waiting = [path for path in waiting if not connectable(path)]
            time.sleep(0.02)
        if waiting:
            print(f"HARNESS conformance: no host serves {waiting}", flush=True)
            return 1
        started = time.monotonic()
        running = {}
        for leg, command, _ in legs:
            output = open(os.path.join(args.work, f"{leg}.out"), "w+")
            running[leg] = (subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT), output)
        times = {}
        while running:
            for leg, (process, output) in list(running.items()):
                if process.poll() is None:
                    continue
                del running[leg]
                times[leg] = (time.monotonic() - started, process.returncode)
                output.seek(0)
                print(f"== {leg}: exit {process.returncode} in {times[leg][0]:.1f} s", flush=True)
                sys.stdout.write(output.read())
                output.close()
                status |= process.returncode != 0
            time.sleep(0.05)
        print("== conformance legs (wall time from the shared start)")
        for leg, _, _ in legs:
            seconds, code = times[leg]
            print(f"   {leg:<14} {seconds:6.1f} s  exit {code}")
        return 1 if status else 0
    finally:
        for host in hosts:
            host.terminate()
        for host in hosts:
            try:
                host.wait(10)
            except subprocess.TimeoutExpired:
                host.kill()
                host.wait()


if __name__ == "__main__":
    sys.exit(main())
