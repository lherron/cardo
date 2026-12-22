"""Offline module validation, on the module's selected interpreter.

Handlers use the same declaration loader as a live process, and the operations
in ``programs/`` are declared as they are when a program starts. Other Python
files are imported in this scratch process under a non-main module name;
programs should keep their run loop behind ``if __name__ == '__main__'``.
"""
import contextlib
import importlib.util
import json
import os
from pathlib import Path
import sys

from cardo.handlers import _DECLARED, _Process, _declare, _violation


def main():
    """Check the module directory named in argv and print one JSON result."""
    base = Path(sys.argv[1])
    # Imported files may print; stdout remains one machine-readable result.
    with contextlib.redirect_stdout(sys.stderr):
        name, app = sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else None
        definitions = json.loads(os.environ.get("CARDO_CHECK_DEFINITIONS") or "{}")
        reserved = json.loads(os.environ.get("CARDO_CHECK_RESERVED") or "[]")
        result = _Process().load({"dir": str(base), "name": name, "app": app,
                                  "definitions": definitions, "reserved": reserved})
        for index, path in enumerate(sorted(base.rglob("*.py"))):
            relative = path.relative_to(base)
            # interfaces/ and data/ are a module's data, never imported.
            if relative == Path("rules.py") or "__pycache__" in relative.parts or relative.parts[0] in ("interfaces", "data") or (relative.parts[0] in ("operations", "checks") and len(relative.parts) == 2):
                continue
            before = len(_DECLARED)
            try:
                # ProgramProcess puts the entry's directory on PYTHONPATH.
                # Give scratch imports that same sibling-module access.
                sys.path.append(str(path.parent))
                spec = importlib.util.spec_from_file_location(f"cardo_check_{index}", path)
                module = importlib.util.module_from_spec(spec)
                sys.modules[spec.name] = module
                spec.loader.exec_module(module)
            except BaseException as exc:
                result["violations"].append(_violation(
                    str(relative), "import_failed", f"{type(exc).__name__}: {exc}",
                    f"fix {relative} so it imports without running its main loop"))
            else:
                if relative.parts[0] == "programs":
                    for entry in _DECLARED[before:]:
                        result["violations"].extend(
                            _declare(entry, name, str(base), app, definitions, reserved)[1])
    print(json.dumps(result))


if __name__ == "__main__":
    main()
