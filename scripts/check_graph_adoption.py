#!/usr/bin/env python3
"""Keep one core graph model, one schema system, and nonvisual on both."""
from pathlib import Path
import re
import sys

core = Path("crates/cardo-core/src")
nonvisual_src = Path("crates/nonvisual-domain/src")
# Production code only: the execution tests take revisions as parameters.
nonvisual = "\n".join(
    path.read_text(encoding="utf-8").split("#[cfg(test)]")[0] for path in sorted(nonvisual_src.rglob("*.rs"))
)
errors = []
for path in core.rglob("*.rs"):
    if re.search(r"pub\s+trait\s+DomainModel\b|struct\s+(Document|Graph)\s*<\s*\w+\s*:\s*DomainModel", path.read_text(encoding="utf-8")):
        errors.append(f"legacy core graph model in {path}")
# The Graph guard is the one owner of a graph's data, and only it installs.
guard = (core / "graph.rs").read_text(encoding="utf-8")
if not re.search(r"pub\s+struct\s+Graph<D: Rules>\s*\{[^}]*\bgraph_data:\s*GraphData,", guard):
    errors.append("cardo-core Graph guard does not own a GraphData")
if re.search(r"pub\s+fn\s+(install|restore)\b", (core / "graph_data.rs").read_text(encoding="utf-8")):
    errors.append("graph data swap is public; only the Graph guard may install")

# Nonvisual is cardo Rules over Graph<NonvisualRules>, and it keeps no
# graph state of its own: no revision counter, undo/redo stack or commit.
if not re.search(r"impl\s+Rules\s+for\s+NonvisualRules\b", nonvisual):
    errors.append("nonvisual does not implement cardo_core::Rules")
if "Graph<NonvisualRules>" not in nonvisual:
    errors.append("nonvisual does not run on Graph<NonvisualRules>")
for pattern, what in [
    (r"\bimpl\s+DomainModel\b", "legacy DomainModel"),
    (r"\b\w*revision\w*\s*:\s*(u64|usize|AtomicU64)", "a revision counter"),
    (r"\b(undo|redo|history)\w*\s*:\s*(Vec|VecDeque)\s*<", "an undo/redo stack"),
    (r"\bfn\s+(commit|undo|redo|apply_atomic)\b", "its own commit/undo/redo"),
    (r"\b(TransactionFacet|HistoryFacet|PersistenceFacet|OwnerScope)\b", "the legacy facet contract"),
]:
    match = re.search(pattern, nonvisual)
    if match:
        errors.append(f"nonvisual declares {what}: {match.group(0)!r}")

# One schema system: Registry schemas only. No JSON Schema checker survives.
# cardo-agent* sits outside the kernel (cardo-agent v1 D1) and validates agent
# tool input against the tool's own JSON Schema; that is not a graph schema.
# The effect-wire reference host declares its tools' schemas the same way.
AGENT_TOOL_SCHEMAS = {Path("crates/cardo-proof/src/agent_serve.rs")}
for path in sorted(Path("crates").glob("*/src/**/*.rs")):
    if path.parts[1].startswith("cardo-agent") or path in AGENT_TOOL_SCHEMAS:
        continue
    text = path.read_text(encoding="utf-8")
    if re.search(r'"oneOf"|"additionalProperties"|validate_result_against_schema', text):
        errors.append(f"second (JSON Schema) schema system in {path}")

if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("graph adoption: ok")
