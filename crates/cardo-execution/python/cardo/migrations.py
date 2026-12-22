"""Pure, payload-to-payload migrations (docs/cardo-lattice-v1.md §3.9)."""
import copy
import importlib.util
import inspect
from pathlib import Path

_DECLARED = []


def migration(type, *, from_version):
    """Rewrite a payload at from_version into the next version."""
    if not isinstance(from_version, int) or isinstance(from_version, bool) or from_version < 1:
        raise ValueError("from_version must be a positive integer")

    def declare(function):
        _DECLARED.append((type, from_version, function))
        return function
    return declare


def load(base, sources=None):
    """Operations may declare migrations; migrations/ can declare them too."""
    files = (sources.get("migrations", {}) if sources is not None else
             {path.name: path.read_text() for path in (Path(base) / "migrations").glob("*.py")})
    for name, source in sorted(files.items()):
        path = Path(base) / "migrations" / name
        spec = importlib.util.spec_from_file_location(f"cardo_migration_{path.stem}", path)
        module = importlib.util.module_from_spec(spec)
        exec(compile(source, str(path), "exec"), module.__dict__)
    functions = {}
    for type_name, version, function in _DECLARED:
        key = (type_name, version)
        if key in functions:
            raise ValueError(f"duplicate migration {type_name} from version {version}")
        if len(inspect.signature(function).parameters) != 1:
            raise ValueError(f"migration {type_name} takes only one payload parameter")
        functions[key] = function
    return functions


def call(functions, args):
    """Run the migration for one type and source version on a copy of the payload."""
    function = functions[(args["type"], args["from_version"])]
    payload = function(copy.deepcopy(args["payload"]))
    if not isinstance(payload, dict):
        raise ValueError("a migration returns an object payload")
    return payload
