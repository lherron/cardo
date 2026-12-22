"""Named value predicates in checks/*.py (docs/cardo-lattice-v1.md §3.15)."""
import importlib.util
import inspect
from pathlib import Path
import sys
import traceback

_DECLARED = []


def check(name):
    """Declare a check: ``@check('notes.note') def predicate(value, registry)``.

    Return [] to accept, or Violation(path, rule, message, fix) values (or
    equivalent dictionaries). The registry is deeply read-only; no graph or
    kernel client is supplied. Checks may read their module's own files; they cannot read other nodes,
    write or call the kernel. A type's validate: true requires a same-named
    check and runs it for every created or changed node in any graph before
    commit and ordinary or batch dry runs. Missing checks refuse load. Checks
    do not run on saved-file load or migration rewrites; changing checks does
    not recheck saved nodes. Checks reload hot with declarations.
    Put @check in checks/*.py only, never operations/.
    """
    def decorate(function):
        _DECLARED.append((name, function))
        return function
    return decorate


def load(base, directory, app=None, sources=None, reserved=()):
    """Import a module's checks/*.py; return its checks by name and the violations."""
    from cardo.handlers import _own_prefix, _violation
    folder = Path(base) / 'checks'
    captured = sources.get('checks', {}) if sources is not None else None
    files = sorted(captured) if captured is not None else sorted(p.name for p in folder.glob('*.py'))
    functions, bad = {}, []
    if files:
        sys.path.insert(0, str(folder))
    for file in files:
        path = folder / file
        before = len(_DECLARED)
        try:
            spec = importlib.util.spec_from_file_location('cardo_checks_' + path.stem, path)
            module = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = module
            source = captured[file] if captured is not None else path.read_bytes()
            exec(compile(source, str(path), 'exec'), module.__dict__)
            for name, function in _DECLARED[before:]:
                if not _own_prefix(name, directory, app, reserved):
                    bad.append(_violation('checks/' + file, 'foreign_prefix', f'check {name!r} does not use an allowed prefix',
                        "use the module's name; only the kernel's own modules may use the kernel's name"))
                    continue
                if name in functions:
                    bad.append(_violation('checks/' + file, 'duplicate_check', f'check {name!r} is declared twice', 'give each check one predicate'))
                    continue
                inspect.signature(function).bind(None, None)
                functions[name] = function
        except BaseException as exc:
            traceback.print_exception(type(exc), exc, exc.__traceback__, file=sys.stderr)
            bad.append(_violation('checks/' + file, 'check_invalid', f'{type(exc).__name__}: {exc}',
                'define an importable @check(name) predicate(value, registry) in checks/*.py'))
        finally:
            del _DECLARED[before:]
    return functions, bad


def run(function, value, registry):
    """Run one check on a value and return its violations, or raise Refusal."""
    from cardo.handlers import Refusal
    from cardo.rules import Violation
    try:
        result = function(value, registry)
    except BaseException as exc:
        traceback.print_exception(type(exc), exc, exc.__traceback__, file=sys.stderr)
        raise Refusal('check_failed', f'check raised {type(exc).__name__}: {exc}',
            'fix the check exception shown in the kernel log') from exc
    fix = 'return [] or a list of Violation(path, rule, message, fix) with nonempty rule, message and fix'
    if not isinstance(result, list):
        raise Refusal('check_contract', 'check did not return a list of violations', fix)
    rows = []
    for item in result:
        row = vars(item) if isinstance(item, Violation) else item
        if (not isinstance(row, dict) or set(row) != {'path', 'rule', 'message', 'fix'}
                or not all(isinstance(v, str) for v in row.values())
                or not all(row[k].strip() for k in ('rule', 'message', 'fix'))):
            raise Refusal('check_contract', 'check returned an invalid violation', fix)
        rows.append(dict(row))
    return {'violations': rows}
