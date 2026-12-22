#!/usr/bin/env python3
"""Keep cardo-agent* product-neutral and out of the kernel (docs/cardo-agent-v1.md §1).

cardo-agent* may reach no agent-harness, GUI or cardo kernel type, either
through its Cargo graph or by naming one in source. Its direct dependencies are
the closed lists below, so a product's crate cannot be added either. cardo's
kernel crates never depend on cardo-agent*, directly or transitively.
"""

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

AGENT_CRATES = {
    "cardo-agent-contracts": {"serde", "serde_json"},
    # The journal hashes bounded capture payloads (sha2) into sqlite (rusqlite).
    # Crossbeam supplies selectable bounded event and worker-death channels.
    # cardo-local is the neutral AF_UNIX type.
    "cardo-agent": {"cardo-local", "cardo-agent-contracts", "crossbeam-channel", "rusqlite", "serde", "serde_json", "sha2", "uuid"},
}
KERNEL_CRATES = ("cardo-core", "cardo-execution", "cardo-runtime")

# Package names no cardo-agent* crate may reach through its resolved graph.
FORBIDDEN_PACKAGE = re.compile(
    r"^(.*codex.*|gpui.*|egui.*|cardo-(core|execution|runtime)|nonvisual-domain)$"
)
# Crate roots no cardo-agent* source may name in a path.
FORBIDDEN_PATH = re.compile(
    r"\b(\w*codex\w*|gpui|egui|cardo_(?:core|execution|runtime)|nonvisual_domain)\s*::"
)


def closure(root_id: str, nodes: dict) -> set[str]:
    seen, stack = set(), [root_id]
    while stack:
        for dep in nodes[stack.pop()]["dependencies"]:
            if dep not in seen:
                seen.add(dep)
                stack.append(dep)
    return seen


def check_graph(errors: list[str]) -> None:
    data = json.loads(
        subprocess.check_output(["cargo", "metadata", "--format-version", "1"], cwd=ROOT, encoding="utf-8")
    )
    packages = {package["id"]: package for package in data["packages"]}
    by_name = {package["name"]: package for package in data["packages"] if package["source"] is None}
    nodes = {node["id"]: node for node in data["resolve"]["nodes"]}

    for crate, allowed in AGENT_CRATES.items():
        package = by_name.get(crate)
        if package is None:
            errors.append(f"missing agent crate: {crate}")
            continue
        for dependency in package["dependencies"]:
            if dependency["name"] not in allowed:
                errors.append(f"{crate} has forbidden dependency: {dependency['name']}")
        for reached in sorted(packages[item]["name"] for item in closure(package["id"], nodes)):
            if FORBIDDEN_PACKAGE.match(reached):
                errors.append(f"{crate} reaches forbidden package: {reached}")

    for crate in KERNEL_CRATES:
        package = by_name.get(crate)
        if package is None:
            errors.append(f"missing kernel crate: {crate}")
            continue
        for reached in sorted(packages[item]["name"] for item in closure(package["id"], nodes)):
            if reached in AGENT_CRATES:
                errors.append(f"{crate} depends on {reached}")


def check_sources(errors: list[str]) -> None:
    for crate in AGENT_CRATES:
        for path in sorted((ROOT / "crates" / crate).rglob("*.rs")):
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                code = line.split("//", 1)[0]
                match = FORBIDDEN_PATH.search(code)
                if match:
                    errors.append(
                        f"{path.relative_to(ROOT)}:{number} names foreign crate {match.group(1)}"
                    )


def main() -> int:
    errors: list[str] = []
    check_graph(errors)
    check_sources(errors)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("agent boundary: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
