"""Graph-owned Python rules (docs/cardo-lattice-v1.md §3.4), in the handler process."""
from dataclasses import dataclass
import importlib.util
import inspect
from pathlib import Path
import sys
import traceback


@dataclass(frozen=True)
class Changes:
    """IDs created, changed and deleted by this candidate (empty on load)."""
    created: frozenset[str]
    changed: frozenset[str]
    deleted: frozenset[str]


@dataclass(frozen=True)
class Violation:
    """One refusal with a location, rule, explanation and actionable fix."""
    path: str
    rule: str
    message: str
    fix: str


def load(base, *, sources=None):
    """Import a module's rules.py; return its validate, or None, and the violations."""
    from cardo.handlers import _violation
    path = Path(base) / "rules.py"
    if sources is not None and sources["rules"] is None:
        return None, []
    if sources is None and not path.is_file():
        return None, []
    try:
        spec = importlib.util.spec_from_file_location("cardo_directory_rules", path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        # Compile bytes directly: a hot edit must never reuse cached bytecode.
        exec(compile(sources["rules"] if sources is not None else path.read_bytes(), str(path), "exec"), module.__dict__)
        validate = getattr(module, "validate", None)
        if not callable(validate):
            raise TypeError("rules.py must define validate(graph, changes)")
        inspect.signature(validate).bind(None, None)
        return validate, []
    except BaseException as exc:
        return None, [_violation("rules.py", "rules_invalid", f"{type(exc).__name__}: {exc}",
                                 "define an importable validate(graph, changes) in rules.py")]


def validate(function, args, registry=None):
    """Run the rules on a candidate graph, under the call's registry snapshot,
    and return their violations."""
    from cardo.handlers import Graph, Refusal
    changes = args["changes"]
    try:
        result = function(Graph(args["snapshot"], registry), Changes(
            *(frozenset(changes[key]) for key in ("created", "changed", "deleted"))))
    except BaseException as exc:
        traceback.print_exception(type(exc), exc, exc.__traceback__, file=sys.stderr)
        raise Refusal("rules_failed", f"rules.py validate raised {type(exc).__name__}: {exc}",
                      "fix the exception in rules.py shown in the kernel log", "rules.py") from exc
    if not isinstance(result, list):
        raise Refusal("rules_contract", "rules.py validate did not return a list of violations",
                      "return [] to accept, or a list of Violation(path, rule, message, fix)", "rules.py")
    rows = []
    for item in result:
        row = vars(item) if isinstance(item, Violation) else item
        if (not isinstance(row, dict) or set(row) != {"path", "rule", "message", "fix"}
                or not all(isinstance(row[k], str) for k in row)
                or not all(row[k].strip() for k in ("rule", "message", "fix"))):
            raise Refusal("rules_contract", "rules.py returned an invalid violation",
                          "give each violation string path, rule, message and nonempty fix fields", "rules.py")
        rows.append(dict(row))
    return {"violations": rows}
