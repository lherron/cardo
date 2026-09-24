#!/usr/bin/env python3
"""Keep one core document model while the nonvisual proof moves to doms."""
from pathlib import Path
import re
import sys

core = Path("crates/cardo-core/src")
nonvisual = Path("crates/nonvisual-domain/src/lib.rs").read_text()
errors = []
for path in core.glob("*.rs"):
    if re.search(r"pub\s+trait\s+DomainModel\b|struct\s+Document\s*<\s*\w+\s*:\s*DomainModel", path.read_text()):
        errors.append(f"legacy core document model in {path}")
# The Document guard is the one owner of a doms document, and only it installs.
guard = (core / "document.rs").read_text()
if not re.search(r"pub\s+struct\s+Document<D: Domain>\s*\{[^}]*\bdoms:\s*Doms,", guard):
    errors.append("cardo-core Document guard does not own a Doms")
if re.search(r"pub\s+fn\s+(install|restore)\b", (core / "doms.rs").read_text()):
    errors.append("doms state swap is public; only the Document guard may install")
if "use cardo_core::doms::{Doms, Node};" not in nonvisual or "pub fn document_from_records(" not in nonvisual:
    errors.append("nonvisual doms document adapter missing")
if re.search(r"impl\s+DomainModel\s+for\s+NonvisualModel", nonvisual):
    errors.append("nonvisual still implements legacy DomainModel")
if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("doms adoption: ok")
