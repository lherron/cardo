"""Module handlers (docs/cardo-lattice-v1.md §3.3, docs/cardo-programs-v1.md §4.5).

A handler is a Python function under a module's `operations/`, declared
by the decorator and its own signature:

    from cardo import operation, Graph

    @operation("notes.archive", effect="write", example={"older_than_days": 30})
    def archive(graph: Graph, older_than_days: int = 30) -> dict:
        \"\"\"Archive every note older than the given number of days.

        :param older_than_days: Notes last changed more than this many days ago are archived.
        \"\"\"
        old = graph.query("notes.note", where={"age_days": {"gt": older_than_days}})
        return graph.propose([{"patch": {"id": n.id, "set": {"archived": True}}} for n in old],
                             value={"archived": len(old)})

The input schema comes from the parameters after `graph` and their
annotations, the description from the docstring's first paragraph, and each
parameter's description from its `:param name:` line. A parameter with no
annotation or no `:param` line refuses the load. `X | None` and
`Optional[X]` allow explicit null; they do not make a parameter optional.
Only a default makes it optional. Omission uses that Python default, while
explicit null passes None. Defaults, including non-JSON sentinels, are not
published in the declaration.

`python -m cardo.handlers` is a module's one handler process. The kernel
(cardo-app) talks to it in the stdio protocol, one JSON line per request
and reply (programs v1 §4.3): `handlers.load {dir, name, socket}` imports
`operations/*.py` and answers the declarations and violations, and each
call is `{op: <operation>, args: {arguments, snapshot?}}`. A write handler
is given a read-only snapshot of its graph; what it reads is recorded and
sent back as `reads`, the node-scoped premise of the edits it proposes. A
read handler returns a value. An unfenced handler (`graph=None`) has no
graph. A short handler is given no client for its own kernel, and a socket it
opens to its own kernel is refused `reentrant_call` at once.

Standard library only.
"""

import copy
from collections.abc import Mapping
import importlib.util
import inspect
import json
import os
import re
import socket as _socket
import sys
import traceback
import types
import typing
import uuid

__all__ = ["operation", "Graph", "Node", "Proposal", "Refusal"]

_ON_GRAPH = object()
_UNSET = object()
_DECLARED = []


class Refusal(Exception):
    """Refuse the call with a code, a message and a fix line (§6.2)."""

    def __init__(self, code, message, fix, path="", details=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.fix = fix
        self.path = path
        if details is not None and (not isinstance(details, dict) or "violations" in details):
            raise ValueError("Refusal details must be an object without reserved violations")
        self.details = dict(details or {})


def operation(name, effect=_UNSET, graph=_ON_GRAPH, example=None, examples=None,
              long=_UNSET, idempotency=None, timeout=None, replaces=None, *,
              inputs=None, output=None, errors=None):
    """Declare `name` as an operation this function answers.

    `effect` is "write" or "read". `graph=None` makes it unfenced: it is
    addressed to the kernel, takes no graph and may act outside cardo.
    `example` is one call's arguments; `examples` a list of `{args, note?}`.
    `long=True, timeout=SECONDS` runs a call independently (§3.10).
    `idempotency` names the string input field used for durable deduplication.
    `inputs` maps ordinary parameter names to complete cardo schema dictionaries;
    `output` is the returned value's schema (Proposal.value for a graph write).
    For example, inputs={"scores": {"kind": "array", "items": {"kind": "number",
    "description": "One score."}}}, output={"kind": "integer", "minimum": 0}.
    Schemas are copied. Parameter prose, requiredness and nullability still come
    from the signature and docstring; overrides may narrow the inferred shape.
    Omitted output stays opaque json; return annotations do not infer it.
    `errors` lists the refusal codes it may return: [{code, description}].

    When an interface file of the module defines `name` (lattice §3.5.1),
    the definition is the declaration: give only `name`, and any field the
    decorator does give must equal the definition's.
    """
    given = {key for key, value in (("effect", effect), ("long", long)) if value is not _UNSET}
    given |= {key for key, value in (("example", example), ("examples", examples),
                                      ("idempotency", idempotency), ("timeout", timeout),
                                      ("replaces", replaces), ("inputs", inputs),
                                      ("output", output), ("errors", errors)) if value is not None}
    if graph is not _ON_GRAPH:
        given.add("graph")

    def declare(function):
        _DECLARED.append({
            "name": name, "effect": "write" if effect is _UNSET else effect, "graph": graph,
            "example": example, "examples": examples, "long": False if long is _UNSET else long,
            "idempotency": idempotency, "timeout": timeout, "replaces": list(replaces or []),
            "function": function, "inputs": inputs, "output": output, "errors": errors,
            "given": given, "file": inspect.getsourcefile(function) or "",
        })
        function.__cardo_operation__ = name
        return function

    return declare


class Node:
    """One node of a snapshot, read-only. `payload` and `domain` are copies.
    `revision` is the revision that last changed it and `created_revision`
    the one that created it; `provider` and `schema_version` are the stored
    identity of its type."""

    __slots__ = ("id", "type", "revision", "payload", "domain", "links",
                 "provider", "schema_version", "created_revision")

    def __init__(self, wire):
        self.id = wire["id"]
        self.type = wire["type"]
        self.revision = wire["updated_revision"]
        self.provider = wire.get("provider")
        self.schema_version = wire.get("schema_version")
        self.created_revision = wire.get("created_revision")
        self.payload = copy.deepcopy(wire.get("payload") or {})
        self.domain = copy.deepcopy(wire.get("domain_attributes") or {})
        self.links = copy.deepcopy(wire.get("hierarchies") or {})

    def __getitem__(self, field):
        return self.payload[field]

    def get(self, field, default=None):
        """One top-level payload field, or `default` when the node has none."""
        return self.payload.get(field, default)

    def __repr__(self):
        return f"Node({self.id!r}, {self.type!r}, revision={self.revision})"


class Proposal:
    """What a write handler returns: edits and the value the caller gets."""

    __slots__ = ("edits", "value")

    def __init__(self, edits, value):
        self.edits = edits
        self.value = value


_EDIT_KINDS = ("set", "patch", "link", "unlink", "remove", "upsert", "remove_by_key")
_OPERATORS = {"eq", "ne", "gt", "gte", "lt", "lte", "in", "exists"}


class Graph:
    """A read-only snapshot of one graph. ``graph.registry`` is the deeply
    read-only registry snapshot current at the call, shared with ctx.registry.
    ``graph.history`` is the owner's deeply read-only ``{undo_depth,
    redo_depth}`` at the snapshot's session and revision (protocol 3.7), or
    None when the snapshot carries no observation; it is no reservation, so
    an undo still presents a fence. Every node it hands out is
    recorded, and so is every type it queries, whatever the query returned.
    Unless the caller fenced the whole graph, they are the premise of what
    the handler proposes: a node it read that another client changes before
    the commit, or any node of a queried type that another client creates,
    removes or changes, inside the filter or not, refuses the call
    `stale_read` (lattice §3.3)."""

    def __init__(self, snapshot, registry=None):
        self._registry = registry if registry is not None else _freeze({"generation":0,"providers":{}})
        fence = snapshot["fence"]
        self.name = fence["document_id"]
        self.session = fence["session"]
        self.revision = fence["revision"]
        history = snapshot.get("history")
        self.history = None if history is None else _freeze(history)
        self._nodes = {wire["id"]: wire for wire in snapshot["nodes"]}
        self._reads = {}
        self._scans = set()
        self._scan_all = False

    @property
    def registry(self):
        return _held(self._registry)

    def _read(self, wire):
        self._reads[wire["id"]] = {"kind": "node", "id": wire["id"],
                                   "revision": wire["updated_revision"]}
        return Node(wire)

    def get(self, id):
        """The node `id`, or None; either way the read is recorded."""
        wire = self._nodes.get(id)
        if wire is None:
            self._reads[id] = {"kind": "absent", "id": id}
            return None
        return self._read(wire)

    def query(self, type=None, where=None):
        """The nodes of `type` (every type when None) whose fields match
        `where`, in id order. `where` maps a dotted payload path (or
        `domain.<attr>`, `id`, `type`, `revision`) to a value, which matches
        by equality, or to one operator: `{"gt": 3}`, with eq, ne, gt, gte,
        lt, lte, in and exists. Each node returned is recorded as read, and
        the type (every type when None) as queried, even when nothing
        matches."""
        if type is None:
            self._scan_all = True
        else:
            self._scans.add(type)
        rows = []
        for id in sorted(self._nodes):
            wire = self._nodes[id]
            if type is not None and wire["type"] != type:
                continue
            if where and not all(_matches(_field(wire, path), want)
                                 for path, want in where.items()):
                continue
            rows.append(self._read(wire))
        return rows

    def nodes(self, type=None):
        """Every node of `type`, recorded as read, as `query` does."""
        return self.query(type)

    def new_id(self, type):
        """A fresh id for a node this handler creates with a `set` edit."""
        return f"{type.rsplit('.', 1)[-1]}-{uuid.uuid4().hex[:12]}"

    def propose(self, edits, value=None):
        """Propose `edits` as one commit and answer `value`. An edit is
        `{"set": {id, type, payload, domain?, links?}}`, `{"patch": {id,
        set?, unset?}}`, `{"link": {id, hierarchy, parent, order?}}`,
        `{"unlink": {id, hierarchy}}`, `{"remove": {id}}`, `{"upsert": {type,
        key, payload}}` or `{"remove_by_key": {type, key}}`."""
        return Proposal([_edit(edit) for edit in edits], value)

    def reads(self):
        """The read predicates recorded so far: each node read or found absent."""
        return list(self._reads.values())

    def scans(self):
        """The types queried, for the kernel that asked; None when none."""
        if not self._scan_all and not self._scans:
            return None
        return {"all": self._scan_all, "types": sorted(self._scans)}


def _edit(edit):
    if not isinstance(edit, dict):
        raise Refusal("edit_rejected", f"an edit is an object, not {edit!r}",
                      "propose edits as {\"patch\": {...}} and the like")
    if "kind" in edit:
        return dict(edit)
    if len(edit) != 1 or next(iter(edit)) not in _EDIT_KINDS:
        raise Refusal("edit_rejected", f"an edit names one kind of {', '.join(_EDIT_KINDS)}: {edit!r}",
                      "propose each edit as {kind: body}, for example {\"patch\": {\"id\": ..., \"set\": {...}}}")
    kind, body = next(iter(edit.items()))
    return {"kind": kind, **body}


def _field(wire, path):
    if path in ("id", "type"):
        return wire[path]
    if path == "revision":
        return wire["updated_revision"]
    value, parts = wire.get("payload") or {}, path.split(".")
    if parts[0] == "domain" and len(parts) > 1:
        value, parts = wire.get("domain_attributes") or {}, parts[1:]
    for part in parts:
        if not isinstance(value, dict) or part not in value:
            return _MISSING
        value = value[part]
    return value


_MISSING = object()


def _matches(value, want):
    if isinstance(want, dict) and len(want) == 1 and next(iter(want)) in _OPERATORS:
        op, operand = next(iter(want.items()))
        if op == "exists":
            return (value is not _MISSING) == bool(operand)
        if value is _MISSING:
            return op == "ne"
        try:
            return {
                "eq": lambda: value == operand, "ne": lambda: value != operand,
                "gt": lambda: value > operand, "gte": lambda: value >= operand,
                "lt": lambda: value < operand, "lte": lambda: value <= operand,
                "in": lambda: value in operand,
            }[op]()
        except TypeError:
            return False
    return value is not _MISSING and value == want


# --- Declarations from signatures ---------------------------------------

_SCALARS = {str: "string", int: "integer", float: "number", bool: "boolean"}


def _schema(annotation, description):
    """The cardo schema for an annotation, or None when it has none."""
    nullable = False
    origin = typing.get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        members = [a for a in typing.get_args(annotation) if a is not type(None)]
        if len(members) == 1:
            annotation, nullable = members[0], True
            origin = typing.get_origin(annotation)
    if annotation in _SCALARS:
        schema = {"kind": _SCALARS[annotation]}
    elif annotation is typing.Any or annotation is dict or annotation is object:
        schema = {"kind": "json"}
    elif annotation is list or origin is list:
        args = typing.get_args(annotation)
        items = _schema(args[0], "")[0] if args else {"kind": "json"}
        if items is None:
            return None, nullable
        schema = {"kind": "array", "items": items}
    elif origin is dict:
        key, values = typing.get_args(annotation)
        values, nullable_values = _schema(values, "")
        if key is not str or values is None:
            return None, nullable
        schema = {"kind": "map", "values": values}
        if nullable_values:
            schema["nullable_values"] = True
    elif origin is typing.Literal:
        values = typing.get_args(annotation)
        if not all(isinstance(v, str) for v in values):
            return None, nullable
        schema = {"kind": "enum", "values": list(values)}
    else:
        return None, nullable
    if description:
        schema["description"] = description
    return schema, nullable


def _compatible_schema(inferred, explicit):
    """Compare annotation shape only; core owns schema syntax and values."""
    if not isinstance(explicit, dict) or inferred["kind"] == "json":
        return True
    kind = explicit.get("kind")
    if kind != inferred["kind"]:
        return False
    if kind == "map" and inferred["values"]["kind"] != "json":
        # Known value nullability must agree; absent means false. A
        # non-boolean flag is left to core admission.
        flag = explicit.get("nullable_values", False)
        if isinstance(flag, bool) and flag != inferred.get("nullable_values", False):
            return False
    if kind in ("array", "map"):
        child = "items" if kind == "array" else "values"
        return _compatible_schema(inferred[child], explicit.get(child))
    if kind == "enum" and isinstance(explicit.get("values"), list):
        return all(value in inferred["values"] for value in explicit["values"])
    return True


_PARAM = re.compile(r"^\s*:param\s+(\w+)\s*:\s*(.*)$")


def _docstring(function):
    """The description (first paragraph) and each `:param name:` line."""
    text = inspect.getdoc(function) or ""
    params, prose, current = {}, [], None
    for line in text.splitlines():
        found = _PARAM.match(line)
        if found:
            current = found.group(1)
            params[current] = found.group(2).strip()
        elif current and line.startswith((" ", "\t")) and line.strip():
            params[current] += " " + line.strip()
        else:
            current = None
            prose.append(line)
    description = " ".join(
        "\n".join(prose).strip().split("\n\n")[0].split()) if prose else ""
    return description, params


def _violation(path, rule, message, fix):
    return {"path": path, "rule": rule, "message": message, "fix": fix}


def _own_prefix(name, directory, app, reserved):
    """Whether `name` is under the module's own name or, for one of a
    kernel's own modules, under any interface that is not reserved."""
    if not isinstance(name, str):
        return False
    if name.startswith(directory + "."):
        return True
    first, _, rest = name.partition(".")
    return bool(app) and bool(rest) and first not in reserved


def _defined(entry, definition, where):
    """The declaration an interface definition gives a handler, or its
    violations: `definition_mismatch` for each decorator field that differs,
    and for a signature that cannot take every input field by keyword."""
    name, function = entry["name"], entry["function"]
    bad = []

    def mismatch(field, message):
        fix = (f"take every input field of interfaces/{name.split('.')[0]}.json's {name} as a keyword "
               "parameter (or **kwargs), and no other required parameter") if field == "signature" else (
               f"remove {field} from @operation: interfaces/{name.split('.')[0]}.json defines it")
        bad.append(_violation(f"{where}.{field}", "definition_mismatch", f"{name}: {message}", fix))

    given = entry.get("given", set())
    unfenced = definition.get("fences") == "none"
    long = bool(definition.get("long", False))
    if "effect" in given and entry["effect"] != definition.get("effect", "write"):
        mismatch("effect", f"effect {entry['effect']!r} differs from the definition's {definition.get('effect', 'write')!r}")
    if "graph" in given and (entry["graph"] is None) != unfenced:
        mismatch("graph", "graph=None differs from the definition's fences")
    if "long" in given and bool(entry["long"]) != long:
        mismatch("long", f"long={entry['long']!r} differs from the definition")
    if "timeout" in given and entry["timeout"] != definition.get("timeout"):
        mismatch("timeout", "timeout differs from the definition")
    if "idempotency" in given:
        field = entry["idempotency"] if isinstance(entry["idempotency"], str) else (entry["idempotency"] or {}).get("field")
        if field != (definition.get("idempotency") or {}).get("field"):
            mismatch("idempotency", "idempotency differs from the definition")
    if "example" in given or "examples" in given:
        examples = list(entry["examples"] or [])
        if entry["example"] is not None:
            examples.insert(0, {"args": entry["example"]})
        if examples != definition.get("examples", []):
            mismatch("examples", "examples differ from the definition")
    if "replaces" in given and list(entry["replaces"]) != definition.get("replaces", []):
        mismatch("replaces", "replaces differs from the definition")
    if "output" in given and entry["output"] != definition.get("output"):
        mismatch("output", "output differs from the definition")
    if "errors" in given and list(entry["errors"]) != definition.get("errors", []):
        mismatch("errors", "errors differ from the definition")
    fields = (definition.get("input") or {}).get("fields") or {}
    if "inputs" in given:
        for field, schema in (entry["inputs"] or {}).items():
            want = {k: v for k, v in (fields.get(field) or {}).items() if k != "description"}
            have = {k: v for k, v in (schema or {}).items() if k != "description"} if isinstance(schema, dict) else schema
            if have != want:
                mismatch(f"inputs.{field}", f"input {field!r} differs from the definition")
    parameters = list(inspect.signature(function).parameters.values())
    context = any(p.name == "ctx" for p in parameters)
    entry["context"] = context
    if long and not context:
        bad.append(_violation(where, "context_parameter", f"{name} takes no context",
                              "add a parameter named ctx"))
    parameters = [p for p in parameters if p.name != "ctx"]
    if not unfenced:
        if not parameters or parameters[0].kind not in (parameters[0].POSITIONAL_ONLY,
                                                       parameters[0].POSITIONAL_OR_KEYWORD):
            bad.append(_violation(where, "graph_parameter", f"{name} takes no graph parameter",
                                  "make the first parameter `graph: Graph`; the definition takes a graph"))
        else:
            parameters = parameters[1:]
    keywords = {p.name for p in parameters if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)}
    any_keyword = any(p.kind is p.VAR_KEYWORD for p in parameters)
    for field in fields:
        if field not in keywords and not any_keyword:
            mismatch("signature", f"the handler cannot take input field {field!r} by keyword")
    for p in parameters:
        if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY) and p.default is p.empty and p.name not in fields:
            mismatch("signature", f"parameter {p.name!r} is required and the definition has no such field")
    entry["graph"] = None if unfenced else _ON_GRAPH
    entry["long"] = long
    entry["effect"] = definition.get("effect", "write")
    declaration = copy.deepcopy(definition)
    declaration["fences"] = "none" if unfenced else "graph"
    return declaration, bad


def _resolved(path):
    """`path` in one comparable form. On Windows the kernel may hand over
    an extended-length path (`\\\\?\\C:\\...`, from Rust's canonicalize) and
    a module's own file may carry 8.3 short names (`PROGRA~1`); realpath
    keeps an existing extended prefix, so drop that first."""
    if os.name == "nt":
        if path.startswith("\\\\?\\UNC\\"):
            path = "\\\\" + path[8:]
        elif path.startswith("\\\\?\\") and path[5:6] == ":":
            path = path[4:]
    return os.path.realpath(path)


def _relative(file, base):
    """`file` relative to `base` for a violation's location, or `file` as
    given when the two share no root."""
    try:
        return os.path.relpath(_resolved(file), _resolved(base))
    except ValueError:
        return file


def _declare(entry, directory, base, app=None, definitions=None, reserved=()):
    """One operation's declaration, or its violations."""
    name, function = entry["name"], entry["function"]
    where = f"{_relative(entry['file'], base) if entry['file'] else 'operations'}:{function.__name__}"
    if isinstance(name, str) and name.split(".")[0] in reserved:
        return {"name": name}, [_violation(where, "name_reserved",
            f"interface {name.split('.')[0]!r} is reserved", "choose an unreserved interface")]
    if definitions and isinstance(name, str) and name in definitions:
        return _defined(entry, definitions[name], where)
    bad = []
    if not _own_prefix(name, directory, app, reserved):
        bad.append(_violation(where, "foreign_prefix",
                              f"operation {name!r} is not named {directory}.<operation>",
                              f"name it {directory}.{function.__name__}: every declaration in the "
                              f"module carries its name {directory!r}; only a kernel's own modules may use another interface"))
    if entry["effect"] not in ("read", "write"):
        bad.append(_violation(where, "invalid_effect", f"effect {entry['effect']!r} is not read or write",
                              "declare effect=\"read\" or effect=\"write\""))
    if entry["long"]:
        if entry["effect"] == "write" and entry["graph"] is not None:
            bad.append(_violation(where, "long_write", f"{name} is a long graph write",
                                  "declare graph=None or effect=\"read\"; call a short write through ctx.app"))
        timeout = entry["timeout"]
        import math
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
            bad.append(_violation(where, "invalid_timeout", f"{name} needs a positive finite timeout",
                                  "declare timeout=SECONDS with a positive number"))
    elif entry["timeout"] is not None:
        bad.append(_violation(where, "invalid_timeout", "timeout belongs to a long operation",
                              "declare long=True or remove timeout"))
    unfenced = entry["graph"] is None
    if entry["graph"] is not _ON_GRAPH and not unfenced:
        bad.append(_violation(where, "invalid_graph", f"graph={entry['graph']!r} is not supported",
                              "leave graph out for an operation on a graph, or pass graph=None for an unfenced one"))
    description, described = _docstring(function)
    if not description:
        bad.append(_violation(where, "undescribed_operation", f"{name} has no docstring",
                              "start the function with a docstring whose first line says what the operation does"))
    try:
        hints = typing.get_type_hints(function)
    except Exception as exc:  # noqa: BLE001 - reported as a violation
        hints = {}
        bad.append(_violation(where, "annotation_invalid", f"{name}'s annotations do not resolve: {exc}",
                              "annotate with types the handler's file imports"))
    parameters = list(inspect.signature(function).parameters.values())
    context = any(p.name == "ctx" for p in parameters)
    if context and not unfenced and not entry["long"] and "ledger" in function.__code__.co_names:
        bad.append(_violation(where, "ledger_in_write", "a short graph handler names a ledger",
                              "append from an unfenced handler, a long operation or a program; a graph handler returns one graph commit"))
    entry["context"] = context
    if entry["long"] and not context:
        bad.append(_violation(where, "context_parameter", f"{name} takes no context",
                              "add a parameter named ctx"))
    parameters = [p for p in parameters if p.name != "ctx"]
    if not unfenced:
        if not parameters or parameters[0].kind not in (parameters[0].POSITIONAL_ONLY,
                                                       parameters[0].POSITIONAL_OR_KEYWORD):
            bad.append(_violation(where, "graph_parameter", f"{name} takes no graph parameter",
                                  "make the first parameter `graph: Graph`, or declare graph=None"))
        else:
            parameters = parameters[1:]
    overrides = entry.get("inputs")
    if overrides is None:
        overrides = {}
    elif not isinstance(overrides, Mapping):
        bad.append(_violation(where, "invalid_inputs", f"{name} inputs is not a mapping",
                              "pass inputs={parameter_name: schema_dictionary}"))
        overrides = {}
    ordinary = {p.name for p in parameters}
    for field, override in overrides.items():
        if field not in ordinary:
            bad.append(_violation(where, "unknown_input", f"{name} inputs names {field!r}, which is not an ordinary parameter",
                                  "use an ordinary signature parameter name; exclude ctx and the graph parameter"))
        elif not isinstance(override, dict):
            bad.append(_violation(f"{where}.{field}", "invalid_input_schema", f"{name} input {field!r} is not a schema dictionary",
                                  "pass a complete cardo schema dictionary for this parameter"))
    output = entry.get("output")
    if output is not None and not isinstance(output, dict):
        bad.append(_violation(where, "invalid_output_schema", f"{name} output is not a schema dictionary",
                              "pass output={kind: ...} as a complete cardo schema dictionary"))
        output = None
    fields, required, nullable_fields = {}, [], []
    for parameter in parameters:
        at = f"{where}.{parameter.name}"
        if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
            bad.append(_violation(at, "variadic_parameter", f"{name} takes *{parameter.name}",
                                  "name every argument as its own annotated parameter"))
            continue
        if parameter.name == "graph":
            bad.append(_violation(at, "graph_parameter",
                                  f"{name} takes an input named graph, which the wire reads as the graph "
                                  "a request addresses, so no call could pass it",
                                  "rename the parameter, or remove graph=None if the operation works on a graph"))
            continue
        if parameter.name not in hints:
            bad.append(_violation(at, "unannotated_parameter",
                                  f"parameter {parameter.name!r} of {name} has no annotation",
                                  f"annotate it, for example `{parameter.name}: str`"))
            continue
        text = described.get(parameter.name, "")
        if not text:
            bad.append(_violation(at, "undescribed_argument",
                                  f"parameter {parameter.name!r} of {name} has no :param line",
                                  f"add `:param {parameter.name}: <what the value means>` to the docstring"))
        schema, nullable = _schema(hints[parameter.name], text)
        if schema is None:
            bad.append(_violation(at, "unsupported_annotation",
                                  f"parameter {parameter.name!r} is annotated {hints[parameter.name]!r}",
                                  "use str, int, float, bool, list[...], dict[str, ...], dict, Literal[...] or Any"))
            continue
        override = overrides.get(parameter.name)
        if isinstance(override, dict):
            if not _compatible_schema(schema, override):
                bad.append(_violation(at, "incompatible_input_schema",
                                      f"{name} input {parameter.name!r} contradicts its annotation shape",
                                      "match the annotated kind, array items, map values and map value nullability; narrow Literal values only"))
            schema = copy.deepcopy(override)
            schema["description"] = text
        fields[parameter.name] = schema
        if nullable:
            nullable_fields.append(parameter.name)
        if parameter.default is parameter.empty:
            required.append(parameter.name)
    examples = list(entry["examples"] or [])
    if entry["example"] is not None:
        examples.insert(0, {"args": entry["example"]})
    declaration = {
        "name": name, "effect": entry["effect"], "description": description,
        "input": {"kind": "object", "fields": fields, "required": required, "nullable": nullable_fields},
        "output": copy.deepcopy(output) if output is not None else {"kind": "json"},
        "fences": "none" if unfenced else "graph",
    }
    if entry["long"]:
        declaration.update(long=True, holds=True, timeout=entry["timeout"])
    if entry["idempotency"] is not None:
        declaration["idempotency"] = {"field": entry["idempotency"]} if isinstance(entry["idempotency"], str) else entry["idempotency"]
    if entry.get("replaces"):
        declaration["replaces"] = entry["replaces"]
    if examples:
        declaration["examples"] = examples
    if entry.get("errors"):
        declaration["errors"] = list(entry["errors"])
    return declaration, bad


# --- The handler process --------------------------------------------------

def _freeze(value):
    if isinstance(value, dict):
        return types.MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze(v) for v in value)
    return value


# In place of a registry, in a process that is not sent one.
_NOT_HELD = object()


def _held(registry):
    if registry is _NOT_HELD:
        raise Refusal("handler_contract", "a program's process holds no registry snapshot",
                      'read it through the kernel: take ctx and call ctx.app.call("registry.discover", {})')
    return registry


def _registry_json_default(value):
    # MappingProxyType supplies the read-only API but JSON's encoder handles
    # only dicts. Preserve its usual checks, including circular references.
    if isinstance(value, types.MappingProxyType):
        return dict(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def registry_json(value):
    """Return an independent JSON copy of a deeply read-only registry value."""
    from collections.abc import Mapping
    if isinstance(value, Mapping):
        return {k: registry_json(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [registry_json(v) for v in value]
    return value


class _Process:
    def __init__(self):
        self.handlers = {}
        self.checks = {}
        self.registry = _freeze({"generation":0,"providers":{}})
        self.rules = None
        self.socket = None
        self.ledgers = None

    def load(self, args):
        directory, base = args["name"], args["dir"]
        self.socket = args.get("socket")
        from cardo.wire import _configure_launch
        _configure_launch(args)
        self.module = args.get("identity")
        self.ledgers = args.get("ledgers")
        if not args.get("independent"):
            _guard(self.socket)
        operations = os.path.join(base, "operations")
        declarations, violations = [], []
        from cardo.checks import _DECLARED as declared_checks
        captured = args.get("sources")
        sources = captured["operations"] if captured is not None else None
        files = sorted(sources) if sources is not None else (sorted(f for f in os.listdir(operations) if f.endswith(".py"))
            if os.path.isdir(operations) else [])
        if files:
            sys.path.insert(0, operations)
        for file in files:
            path = os.path.join(operations, file)
            before = len(_DECLARED)
            before_checks = len(declared_checks)
            module = f"cardo_dir_{re.sub(r'[^0-9A-Za-z_]', '_', directory)}.{file[:-3]}"
            try:
                spec = importlib.util.spec_from_file_location(module, path)
                loaded = importlib.util.module_from_spec(spec)
                sys.modules[module] = loaded
                # Compile the generation's captured bytes: no pycache timestamp race,
                # and a per-call worker never imports a newer handler generation.
                source = sources[file] if sources is not None else open(path, encoding="utf-8").read()
                exec(compile(source, path, "exec"), loaded.__dict__)
            except BaseException as exc:  # noqa: BLE001 - one violation per file
                del _DECLARED[before:]
                line = traceback.extract_tb(exc.__traceback__)
                at = next((f"operations/{file}:{frame.lineno}" for frame in reversed(line)
                           if frame.filename == path), f"operations/{file}")
                if isinstance(exc, SyntaxError) and exc.lineno:
                    at = f"operations/{file}:{exc.lineno}"
                violations.append(_violation(at, "import_failed", f"{type(exc).__name__}: {exc}",
                                             f"fix operations/{file} so it imports, then load the module again"))
                continue
            if len(declared_checks) > before_checks:
                violations.append(_violation(f"operations/{file}", "check_location",
                    "checks belong in checks/*.py", "move the @check declaration from operations/ into checks/"))
                del declared_checks[before_checks:]
            for entry in _DECLARED[before:]:
                declaration, bad = _declare(entry, directory, base, args.get("app"),
                                            args.get("definitions") or {}, set(args.get("reserved") or ()))
                violations.extend(bad)
                if declaration["name"] in self.handlers:
                    violations.append(_violation(f"operations/{file}", "duplicate_operation",
                                                 f"{declaration['name']} is declared twice",
                                                 "give each operation one handler"))
                    continue
                self.handlers[declaration["name"]] = (entry, declaration)
                declarations.append(declaration)
        from cardo.checks import load as load_checks
        self.checks, bad = load_checks(base, directory, args.get("app"), captured, set(args.get("reserved") or ()))
        violations.extend(bad)
        from cardo.rules import load as load_rules
        self.rules, bad = load_rules(base, sources=captured)
        violations.extend(bad)
        from cardo import migrations
        try:
            self.migrations = migrations.load(base, sources=captured)
        except Exception as exc:
            violations.append(_violation("migrations", "migration_declaration", str(exc),
                                         "declare one payload migration per type and source version"))
            self.migrations = {}
        return {"operations": declarations, "checks": [{"name": n} for n in self.checks], "violations": violations,
                "migrations": [{"type": t, "from_version": v} for t, v in self.migrations]}

    def call(self, name, args, context=None):
        entry, declaration = self.handlers[name]
        arguments = args.get("arguments") or {}
        if entry.get("context"):
            context = context or Context(None, None)
            context.caller = args.get("caller")
            context.registry = self.registry
            arguments = {**arguments, "ctx": context}
        if declaration["fences"] == "none":
            result = _invoke(entry["function"], arguments)
            if isinstance(result, Proposal):
                raise Refusal("handler_contract", f"{name} is unfenced and proposed edits",
                              "an unfenced handler returns a value; write a graph through a graph operation")
            return {"value": result}
        graph = Graph(args["snapshot"], self.registry)
        graph_parameter = next(p for p in inspect.signature(entry["function"]).parameters
                               if p != "ctx")
        result = _invoke(entry["function"], {graph_parameter: graph, **arguments})
        if declaration["effect"] == "read":
            if isinstance(result, Proposal):
                raise Refusal("handler_contract", f"{name} is a read and proposed edits",
                              "declare it effect=\"write\", or return a value")
            return {"value": result}
        if not isinstance(result, Proposal):
            result = Proposal([], result)
        reply = {"value": result.value, "edits": result.edits, "reads": graph.reads()}
        # Only a kernel that asks understands scans; an older one refuses
        # any member it does not know.
        scans = graph.scans() if args.get("record_scans") is True else None
        if scans is not None:
            reply["scans"] = scans
        return reply


def _invoke(function, arguments):
    # Preserve positional-only graph/context parameters as well as keyword ctx.
    positional = []
    keywords = dict(arguments)
    for parameter in inspect.signature(function).parameters.values():
        if parameter.kind is parameter.POSITIONAL_ONLY:
            positional.append(keywords.pop(parameter.name, parameter.default))
    return function(*positional, **keywords)


def _guard(path):
    """A short handler never calls its own kernel (§3.3): connecting to the
    kernel's own socket from this process refuses `reentrant_call`."""
    if not path:
        return
    from cardo import local
    own = os.path.normcase(os.path.realpath(path))
    connect = _socket.socket.connect

    def check(address):
        if isinstance(address, (str, bytes)):
            target = os.fsdecode(address)
            if os.path.normcase(os.path.realpath(target)) == own:
                raise Refusal("reentrant_call",
                              "a short handler called its own kernel; the call would wait on the "
                              "handler process it is running in",
                              "read what it needs from its graph, or declare the operation long=True, "
                              "timeout=SECONDS and call the kernel through ctx.app; a graph write "
                              "cannot be long")

    def guarded(self, address):
        if self.family == getattr(_socket, "AF_UNIX", 1):
            check(address)
        return connect(self, address)

    local._guard = check
    _socket.socket.connect = guarded


def _error(exc):
    if isinstance(exc, Refusal):
        return {"code": exc.code, "message": exc.message,
                "details": {**exc.details, "violations": [_violation(exc.path, exc.code, exc.message, exc.fix)]}}
    from cardo.wire import Refused
    if isinstance(exc, Refused) and isinstance(exc.code, str):
        return {"code": exc.code, "message": exc.message,
                "details": exc.details if isinstance(exc.details, dict) else {}}
    text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    sys.stderr.write(text)
    sys.stderr.flush()
    last = traceback.extract_tb(exc.__traceback__)
    at = f"{last[-1].filename}:{last[-1].lineno}" if last else ""
    message = f"{type(exc).__name__}: {exc}"
    return {"code": "handler_failed", "message": message,
            "details": {"traceback": text[-4096:], "violations": [_violation(
                at, "handler_failed", message, "fix the exception the kernel log shows at that line")]}}


class Context:
    """Per-call caller, with capabilities supplied by the handler kind.

    ``ctx.registry`` is the deeply read-only snapshot current at this call,
    shared with graph.registry: {generation, providers: {identity: {identity,
    version, metadata, types: {name: declaration}}}}. Absent metadata is {}.
    Unfenced, graph and long handlers all receive it without a kernel call."""
    def __init__(self, socket, progress, ledgers=None, caller=None, owner=None, module=None):
        self.caller = caller
        self.module = module
        self._socket = socket
        self._owner = owner
        self._progress = progress
        self._ledgers = ledgers

    def __getattr__(self, name):
        if name == "app" and self._socket:
            from cardo import mount
            client = mount(socket=self._socket, owner=self._owner)
            self.app = client
            return client
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    @property
    def registry(self):
        return _held(self._registry)

    @registry.setter
    def registry(self, value):
        self._registry = value

    def close(self):
        client = self.__dict__.pop("app", None)
        if client is not None:
            client.close()

    def ledger(self, name):
        """The module's managed ledger `name`; a graph handler that is not long has none."""
        from cardo.ledgers import Ledger
        return Ledger(self._ledgers, name)

    def progress(self, value):
        """Emit a progress value to watchers; it is not kept."""
        self._progress(value)


def main(independent=False):
    """Serve the handler process's requests on stdio until shutdown or EOF."""
    from cardo import worker
    channel = worker._take_channel()
    process = _Process()
    for line in worker._request_lines(interrupt_on_eof=independent):
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
            if not isinstance(request, dict):
                raise ValueError("request must be a JSON object")
            request_id, op, args = request.get("id"), request.get("op"), request.get("args") or {}
        except ValueError as exc:
            worker._send(channel, worker._strict({"id": None, "ok": False, "error": {
                "code": "malformed_request", "message": str(exc), "details": {}}}))
            continue
        try:
            if op == "worker.runtime_info":
                result = {"python": sys.executable, "version": list(sys.version_info[:3])}
            elif op == "worker.activate":
                result = {"activated": []}
            elif op == "worker.shutdown":
                worker._write(channel, {"id": request_id, "ok": True, "result": {}})
                return 0
            elif op == "handlers.load":
                result = process.load(args)
            elif op == "registry.snapshot":
                process.registry = _freeze(args)
                result = {"generation": args["generation"]}
            elif op in ("checks.run", "validate"):
                from cardo.checks import run
                name = args["check"] if op == "checks.run" else args["node"]["type"]
                value = args["value"] if op == "checks.run" else args["node"]
                if name not in process.checks:
                    raise Refusal("check_missing", f"check {name!r} is not declared", "load the provider declaring the check")
                result = run(process.checks[name], value, process.registry)
            elif op == "rules.validate":
                from cardo.rules import validate as validate_rules
                result = validate_rules(process.rules, args, process.registry)
            elif op == "handlers.migrate":
                from cardo.migrations import call
                result = call(process.migrations, args)
            elif op in process.handlers:
                context = None
                entry = process.handlers[op][0]
                if entry.get("context"):
                    context = Context(process.socket if entry["long"] else None,
                        lambda value: worker._write(channel, {"id": request_id, "progress": value}),
                        process.ledgers if entry["graph"] is None or entry["long"] else None,
                        args.get("caller"), args.get("owner"), process.module)
                try:
                    result = process.call(op, args, context)
                finally:
                    if context is not None:
                        context.close()
            else:
                worker._write(channel, {"id": request_id, "ok": False, "error": {
                    "code": "unknown_operation", "message": f"no handler for {op!r}", "details": {}}})
                continue
            try:
                text = worker._strict({"id": request_id, "ok": True, "result": result}, default=_registry_json_default)
            except (TypeError, ValueError) as exc:
                raise Refusal("handler_contract", f"the result is not strict JSON: {exc}",
                              "return only JSON values: dicts, lists, strings, numbers, booleans and None") from exc
        except Exception as exc:  # noqa: BLE001 - the reply carries it
            text = worker._strict({"id": request_id, "ok": False, "error": _error(exc)})
        worker._send(channel, text)
    return 0


if __name__ == "__main__":
    # Run the imported module's loop, so handlers that `from cardo import
    # operation` declare into the same table this process serves.
    from cardo.handlers import main as _main
    sys.exit(_main())
