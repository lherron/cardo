#!/usr/bin/env python3
"""Reject dependencies outside the kernel's declared layering boundary."""

import json
import subprocess
import sys


ALLOWED = {
    "cardo-core": {"im", "regex", "rpds", "serde", "serde_json"},
    "cardo-execution": {"cardo-core", "serde_json"},
    "cardo-runtime": {"cardo-core", "cardo-execution", "crossbeam-channel", "serde", "serde_json", "uuid"},
}


def main() -> int:
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"], text=True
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
