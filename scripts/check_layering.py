#!/usr/bin/env python3
"""Reject dependencies outside the kernel's declared layering boundary."""

import json
import subprocess
import sys


ALLOWED = {
    "cardo-local": {"socket2", "windows-sys"},
    "cardo-core": {"im", "libc", "windows-sys", "regex", "rpds", "serde", "serde_json"},
    "cardo-execution": {"cardo-core", "serde_json", "windows-sys"},
    # cardo-store for the LedgerSource trait a ledger source implements
    # (`docs/cardo-wire-v3.md` §13); the runtime opens no database and links no SQLite of its own.
    # libc for the process readings perf.snapshot serves (getrusage,
    # task_threads/thread_info; `docs/cardo-wire-v3.md` §27).
    "cardo-runtime": {
        "cardo-core", "cardo-execution", "cardo-store", "crossbeam-channel", "libc", "serde", "serde_json",
        "uuid", "cardo-local", "windows-sys",
    },
}


def main() -> int:
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"], encoding="utf-8"
        )
    )
    packages = {package["name"]: package for package in metadata["packages"]}
    errors = []
    for crate, allowed in ALLOWED.items():
        package = packages.get(crate)
        if package is None:
            errors.append(f"missing kernel crate: {crate}")
            continue
        for dependency in package["dependencies"]:
            name = dependency["name"]
            if name not in allowed:
                errors.append(f"{crate} has forbidden dependency: {name}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("kernel layering: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
