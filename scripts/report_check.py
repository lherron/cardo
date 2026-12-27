"""Print one evidence line for a Cardo delivery report."""

import argparse
import json
import shlex
import subprocess
import sys
from pathlib import Path


def read(*command):
    return subprocess.check_output(command, text=True).strip()


def local(sha, log, command):
    def matches():
        return read("git", "rev-parse", "HEAD") == sha and not read("git", "status", "--porcelain")

    label = f"Local {sha} {shlex.join(command)} log={log}"
    if not matches():
        return "INCONCLUSIVE", f"{label} (wrong HEAD or dirty checkout)"
    with log.open("x", encoding="utf-8") as output:
        print(f"{label} PENDING", file=output, flush=True)
        print(f"{label} PENDING", flush=True)
        code = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT).returncode
        verdict = "PASS" if code == 0 else "FAIL"
        if not matches():
            verdict = "INCONCLUSIVE (checkout changed)"
        result = f"{label} exit={code}"
        print(f"\n{result} {verdict}", file=output)
        return verdict, result


def ci(sha, run):
    fields = "databaseId,attempt,workflowName,headSha,status,conclusion"
    data = json.loads(read("gh", "run", "view", str(run), "--repo", "lherron/cardo",
                           "--json", fields))
    label = f"CI {sha} ci https://github.com/lherron/cardo/actions/runs/{run}"
    attempt = data["attempt"]
    if (data["databaseId"] != run or data["workflowName"] != "ci"
            or data["headSha"] != sha or type(attempt) is not int or attempt < 1):
        return "INCONCLUSIVE", (
            f"{label} (received {data['workflowName']} run={data['databaseId']} "
            f"attempt={attempt} head={data['headSha']})"
        )
    status, conclusion = data["status"], data["conclusion"]
    verdict = "INCONCLUSIVE"
    if status == "completed":
        if conclusion == "success":
            verdict = "PASS"
        elif conclusion in ("failure", "timed_out"):
            verdict = "FAIL"
    elif status in ("queued", "in_progress", "waiting", "pending", "requested"):
        verdict = "PENDING"
    return verdict, f"{label}/attempts/{attempt} {status}/{conclusion or '-'}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision")
    modes = parser.add_subparsers(required=True)
    remote = modes.add_parser("ci")
    remote.add_argument("run", type=int)
    here = modes.add_parser("local")
    here.add_argument("log", type=Path)
    here.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if hasattr(args, "command") and not args.command:
        parser.error("provide the local check command")
    try:
        sha = read("git", "rev-parse", "--verify", "--end-of-options", args.revision + "^{commit}")
        if hasattr(args, "run"):
            verdict, report = ci(sha, args.run)
        else:
            verdict, report = local(sha, args.log, args.command)
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError, TypeError) as error:
        sys.exit(f"{shlex.join(sys.argv[1:])} INCONCLUSIVE ({error})")
    print(report, verdict)
    return 0 if verdict == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
