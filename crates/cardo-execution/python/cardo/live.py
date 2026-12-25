"""A protocol 3 client built from live discovery with optional typed refusals."""
import json
import os
from pathlib import Path
import re
import sys
from types import SimpleNamespace

from cardo import wire, _registry
from cardo.schema import json_schema, validate


_DEFAULT_TABLE = object()
_default_errors = {}


def _error_classes(table):
    wire._check_table(table)
    return dict(getattr(table, 'ERRORS', None) or {})


def use_errors(table):
    """Set the refusal table for future live clients in this process."""
    global _default_errors
    _default_errors = _error_classes(table)


def _platform_root():
    if os.name == 'nt':
        return Path(os.environ.get('LOCALAPPDATA') or Path.home() / 'AppData/Local') / 'cardo'
    data = os.environ.get('XDG_DATA_HOME')
    return Path(data) / 'cardo' if data else Path.home() / '.local/share/cardo'


def _root(root):
    return Path(root or os.environ.get('CARDO_RUN_ROOT') or os.environ.get('CARDO_ROOT')
                or _platform_root())


def mounts(*, root=None):
    """Read the live local registry. Records retain every kernel field."""
    rows = []
    for path in sorted((_root(root) / 'run/cardo/kernels').glob('*.json')):
        try:
            with _registry.open_file(path) as source:
                record = json.load(source)
            pid = record['pid']
            if record.get('state') == 'failed' or type(pid) is not int or pid <= 0 or not _registry.pid_runs(pid):
                continue
            with _registry.open_file(record['socket'] + '.lock', 'r+b') as lock:
                if not _registry.locked(lock):
                    continue
            rows.append(record)
        except (OSError, ValueError, KeyError, TypeError, OverflowError):
            continue
    return rows


def _class_name(code):
    name = ''.join(p[:1].upper() + p[1:] for p in re.split(r'[^A-Za-z0-9]+', code) if p)
    return name if name and not name[0].isdigit() else 'Refused' + name


class _Ops:
    def __init__(self, client):
        self._client = client

    def __getitem__(self, name):
        self._client._refresh()
        declaration = self._client.operations.get(name) or self._client._retired.get(name)
        if declaration is None:
            raise AttributeError(name)

        def invoke(**arguments):
            return self._client.call(name, arguments)
        invoke.__name__ = name.replace('.', '_')
        invoke.__doc__ = declaration.get('description', '') + '\n\nArguments:\n' + json.dumps(declaration.get('input', {}), indent=2) + '\n\nExamples:\n' + json.dumps(declaration.get('examples', []), indent=2)
        return invoke

    def __getattr__(self, name):
        self._client._refresh()
        matches = [op for op in self._client.operations.keys() | self._client._retired.keys() if op.replace('.', '_') == name]
        if len(matches) != 1:
            raise AttributeError(f'{name}: use ops["qualified.operation"] for an exact name')
        return self[matches[0]]

    def __dir__(self):
        self._client._refresh()
        return sorted(name.replace('.', '_') for name in self._client.operations)


def _target_input(declaration):
    return (declaration.get('provider') != 'cardo'
            and 'target' in declaration.get('input', {}).get('fields', {}))


class _Arguments(dict):
    """Arguments plus the transport-only fence, kept out of operation input."""
    def __init__(self, arguments, target):
        super().__init__(arguments)
        self.target = target


def _resolve_caller():
    """Who this process calls as, in the wire's order; None when unknown."""
    for name in ('CARDO_CALLER', 'PRAESIDIUM_CALLER', 'ASP_HANDLE'):
        if wire._valid_caller(os.environ.get(name)):
            return os.environ[name]
    return 'tty' if sys.stdin is not None and not sys.stdin.closed and sys.stdin.isatty() else None


class Client(wire.Client):
    """Live catalogue and error classes; one thread, no automatic call retry.

    call answers result; reply answers the full envelope (fence, receipt,
    generation). last_reply retains it as well. Pass a read’s fence as
    args["fence"]; a declared args["target"] remains operation input. Reuse a read's fence only on that same kernel.
    An omitted caller comes from the environment, as the cardo CLI's does.
    """
    def __init__(self, socket, *, program=None, timeout=30.0, owner=None, client='cardo-python/3', caller=None, graph=None, transcript=None, protocol=None, table=_DEFAULT_TABLE):
        self._classes = _default_errors.copy() if table is _DEFAULT_TABLE else _error_classes(table)
        super().__init__(wire._Opener(str(socket)), program=program, timeout=timeout, client=client, caller=_resolve_caller() if caller is None else caller, transcript=transcript or os.environ.get('CARDO_RUN_TRANSCRIPT'))
        self.protocol = protocol
        self.owner = owner
        self.graph = graph
        self.discovery = {}
        self.operations = {}
        self._retired = {}
        self.errors = SimpleNamespace()
        self.generation = None
        self._observed = None
        self.last_reply = None
        self.ops = _Ops(self)
        self._open()
        self._refresh()

    def _request(self, transport, op, args, deadline):
        self._next_id += 1
        request = {'id': self._next_id, 'op': op, 'args': dict(args or {}), **self._labels}
        if getattr(args, 'target', None) is not None:
            request['target'] = args.target
        if self.owner is not None:
            request['owner'] = self.owner
        self._send(transport, request, deadline)
        return self._next_id

    def _answer(self, op, reply, request_id):
        self.last_reply = reply
        if 'generation' in reply:
            self._observed = reply['generation']
        return super()._answer(op, reply, request_id)

    def _refused(self, error, request_id):
        code = error.get('code') if isinstance(error, dict) else None
        cls = self._classes.get(code)
        if cls is None:
            return super()._refused(error, request_id)
        return cls(error.get('message', ''), error.get('details', {}), request_id=request_id)

    def _raw(self, op, args, timeout=None, target=None):
        args = _Arguments(args, target)
        try:
            return self._exchange(self._open(), op, args, timeout)
        except (wire.CallTimeout, wire.Disconnected, wire.ProtocolViolation) as error:
            raise self._fail(error)
        except wire.Refused:
            raise
        except BaseException:
            self._fail(wire.Disconnected('a call was interrupted'))
            raise

    def _refresh(self):
        if self.discovery and self._observed == self.generation:
            return
        args = {} if self.generation is None else {'since': self.generation}
        discovered = self._raw('registry.discover', args)['result']
        if 'since' not in discovered:
            self.discovery = discovered
        elif discovered.get('whole'):
            self.discovery = discovered['discovery']
        else:
            for family in set(discovered.get('added', {})) | set(discovered.get('changed', {})) | set(discovered.get('removed', {})):
                key = 'code' if family == 'errors' else 'name'
                rows = {row[key]: row for row in self.discovery.get(family, [])}
                for name in discovered.get('removed', {}).get(family, []):
                    rows.pop(name, None)
                for change in ('added', 'changed'):
                    rows.update((row[key], row) for row in discovered.get(change, {}).get(family, []))
                self.discovery[family] = list(rows.values())
            self.discovery['generation'] = discovered['generation']
        self.generation = self.discovery['generation']
        self._observed = self.generation
        operations = {entry['name']: entry for entry in self.discovery['operations']}
        self._retired.update((name, entry) for name, entry in self.operations.items() if name not in operations)
        self.operations = operations
        for entry in self.discovery['errors']:
            code = entry['code']
            if code not in self._classes:
                self._classes[code] = type(_class_name(code), (wire.Refused,),
                                           {'code': code, '__doc__': entry.get('description', '')})
            setattr(self.errors, code, self._classes[code])
            setattr(self.errors, _class_name(code), self._classes[code])

    def _envelope_fence(self):
        protocol = self.protocol or self.discovery.get('protocol', {})
        return (protocol.get('major', 0), protocol.get('minor', 0)) >= (3, 2)

    _LIFECYCLE = {'graph.open': ('replace', 'discard'), 'graph.close': ('expected', 'discard'),
                  'graph.save': ('copy',)}

    def _check_lifecycle(self, op, arguments):
        """Protocol 3.5's lifecycle members are never sent to an older kernel."""
        protocol = self.protocol or self.discovery.get('protocol', {})
        if (op == 'graph.save' and ('fence' in arguments or 'target' in arguments)
                and (protocol.get('major', 0), protocol.get('minor', 0)) < (3, 6)):
            raise ValueError('the kernel is older than 3.6; update it to save with an observed whole-graph fence')
        if ((protocol.get('major', 0), protocol.get('minor', 0)) < (3, 5)
                and any(member in arguments for member in self._LIFECYCLE.get(op, ()))):
            raise ValueError('the kernel is older than 3.5; update it to use a guarded close, a replacement or a copy')

    def _check_target_input(self, declaration):
        if _target_input(declaration) and not self._envelope_fence():
            raise ValueError('the kernel is older than 3.2; update it to call a kernel operation with a target input')

    def reply(self, op, args=None, timeout=None):
        """Call once and retain the complete wire response."""
        self._refresh()
        arguments = dict(args or {})
        declaration = self.operations.get(op)
        target = None
        target_input = declaration is not None and _target_input(declaration)
        if declaration is not None:
            self._check_target_input(declaration)
        self._check_lifecycle(op, arguments)
        if declaration is not None and declaration.get('fences_on') == 'graph':
            fence = arguments.pop('fence', None)
            if fence is not None:
                if self._envelope_fence():
                    target = {'fence': fence}
                else:
                    arguments['target'] = {'fence': fence}
            if self._envelope_fence() and not target_input and 'target' in arguments:
                if target is not None:
                    raise ValueError('give the fence once, as fence or target')
                target = arguments.pop('target')
            if 'graph' not in arguments:
                arguments['graph'] = self._graph()
        if declaration is not None:
            checked = dict(arguments)
            if declaration.get('fences_on') == 'graph':
                if not target_input:
                    checked.pop('target', None)
                if 'graph' not in declaration['input'].get('fields', {}):
                    checked.pop('graph', None)
            validate(checked, json_schema(declaration['input']))
        # Unknown operations reach the kernel: its fix can name a replacement.
        return self._raw(op, arguments, timeout, target)

    def call(self, op, args=None, timeout=None):
        """Call an operation and answer its `result`."""
        return self.reply(op, args, timeout).get('result')

    def _open_graphs(self):
        """The owner's open graphs by name, without nodes where the kernel can leave them out."""
        self._refresh()
        fields = self.operations.get('resync', {}).get('input', {}).get('fields', {})
        return self.call('resync', {'nodes': False} if 'nodes' in fields else None)['graphs']

    def _graph(self, graph=None):
        graph = graph or self.graph
        if graph is None:
            graphs = self._open_graphs()
            if len(graphs) != 1:
                raise ValueError('select one graph with mount("name/graph") or graph=NAME')
            graph = next(iter(graphs))
        return graph

    def query(self, type=None, where=None, *, graph=None):
        """The handler Graph read API: Nodes in id order, with this read's fence.

        Uses the same snapshot predicates as a handler; .rows is the same
        sequence and .fence can be passed to batch or a fenced operation.
        """
        from cardo.handlers import Graph
        snapshot, fence = self._snapshot(graph)
        return Nodes(Graph(snapshot).query(type, where), fence)

    def _snapshot(self, graph=None):
        graph = self._graph(graph)
        result = self.call('graph.inspect', {'graph': graph})
        fence = {'kind': 'whole_graph', 'graph': graph, 'session': result['session'],
                 'revision': result['revision']}
        snapshot = {'fence': dict(fence, document_id=graph), 'nodes': result['nodes']}
        return snapshot, fence

    def get(self, id, *, graph=None):
        """The node id or None, with the same Node shape as Graph.get."""
        from cardo.handlers import Graph
        snapshot, _ = self._snapshot(graph)
        return Graph(snapshot).get(id)

    def ids(self, n, *, graph=None):
        """Reserve n node ids before queuing calls that refer to them."""
        graph = self._graph(graph)
        _, fence = self._snapshot(graph)
        return self.call('ids.provision', {'graph': graph, 'count': n, 'target': {'fence': fence}})['ids']

    def batch(self, *, fence, graph=None, live=False):
        """Commit calls once; live=True previews each call and returns its value."""
        from cardo.batch import Batch
        return Batch(self, fence, graph, live=live)

    def card(self):
        """The kernel's card: the compact description an operator loads."""
        return self.call('registry.discover', {'card': True})

    def describe(self, name):
        """Discovery for one operation or, when no operation has the name, one type."""
        self._refresh()
        if name in self.operations or name in self._retired:
            return self.call('registry.discover', {'operation': name})
        return self.call('registry.discover', {'type': name})

    def open_watch(self, graph, type=None, where=None, fields=None):
        """A protocol 3 query subscription on its own connection."""
        args = {'graph': graph}
        for key, value in (('type', type), ('where', where), ('fields', fields)):
            if value is not None:
                args[key] = value
        return wire.Watch(self, args)

    def watch(self, graph, type=None, where=None, fields=None):
        """open_watch plus wait() on that one watch: yields Change values."""
        return self._follow(self.open_watch(graph, type, where, fields))

    def tools(self):
        """Every current operation as a model tool, using JSON Schema."""
        self._refresh()
        return [{'name': op['name'], 'description': op.get('description', ''),
                 'input_schema': json_schema(op['input'])}
                for op in self.operations.values()]


def mount(name=None, *, root=None, socket=None, owner=None, program=None, table=_DEFAULT_TABLE, **options):
    """Find a live mount and discover it. socket bypasses only registry lookup.

    name may be mount@owner; several owners without a default require owner.
    root selects a scratch registry, default $CARDO_ROOT, else the platform
    default ($XDG_DATA_HOME/cardo or ~/.local/share/cardo; %LOCALAPPDATA%\\cardo).
    table.ERRORS supplies Refused subclasses by code. Omit table for the
    process default, or pass None to use the generated classes.
    """
    if name is not None and '/' in name:
        name, options['graph'] = name.split('/', 1)
    if name is not None and '@' in name:
        name, owner = name.split('@', 1)
    if socket is None:
        record = next((row for row in mounts(root=root) if row['name'] == name), None)
        if record is None:
            raise wire.Refused(f'{name} is not live; start it or name a mount from cardo.mounts()', code='mount_not_live')
        if record.get('protocol', {}).get('major') != 3:
            raise wire.Refused('move the kernel to protocol 3, or use its matching client', code='protocol_mismatch')
        socket = record['socket']
        options['protocol'] = record['protocol']
    return Client(socket, owner=owner, program=program, table=table, **options)


class Nodes(list):
    """A sequence of handler Nodes, with the fence of the read."""
    def __init__(self, rows, fence):
        super().__init__(rows)
        self.fence = fence

    @property
    def rows(self):
        """This same sequence, under the name a query result uses."""
        return self


def search(words, *, root=None):
    """Search the CLI's live generation-aware index, with identical results."""
    import subprocess
    import shutil
    cli = os.environ.get('CARDO_RUN_CLI') or shutil.which('cardo')
    if cli is None:
        raise RuntimeError('cardo search needs the cardo CLI on PATH')
    terms = words.split() if isinstance(words, str) else list(words)
    reply = subprocess.run([cli, '--root', str(_root(root)), 'help', 'search', *terms],
                           capture_output=True, text=True, check=False)
    result = json.loads(reply.stdout)
    if reply.returncode:
        error = result.get('error', {})
        raise wire.Refused(error.get('message', reply.stderr), error.get('details'), code=error.get('code'))
    return result
