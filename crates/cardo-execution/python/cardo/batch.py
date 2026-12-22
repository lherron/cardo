"""One graph's calls: queued, or previewed after each call with live=True."""
from cardo.live import _Ops, _target_input


class Result:
    """A call's value, available only after the batch commits."""
    def __init__(self):
        self._ready = False
        self._value = None

    @property
    def value(self):
        """The call's result; raises RuntimeError before the batch commits."""
        if not self._ready:
            raise RuntimeError('the batch result exists after the block commits')
        return self._value


class Batch:
    """Calls on one graph, committed together when the `with` block ends.

    An exception inside the block commits nothing.
    """

    def __init__(self, client, fence, graph=None, *, live=False):
        self.live = live
        self.changed = None
        self.client = client
        self.fence = fence
        self.graph = graph
        self.calls = []
        self.results = []
        self.ops = _Ops(self)
        self.reply = None
        self._state = 'new'

    def _refresh(self):
        # Discovery is read before entering the block; queuing sends nothing.
        pass

    @property
    def operations(self):
        """The client's current operation declarations, by name."""
        return self.client.operations

    @property
    def _retired(self):
        return self.client._retired

    def call(self, name, args=None, **arguments):
        """Queue one call and return its Result, or its previewed value when live."""
        if self._state != 'open':
            raise RuntimeError('queue calls inside the batch block')
        args = dict(args or {}, **arguments)
        declaration = self.operations.get(name, {})
        self.client._check_target_input(declaration)
        reserved = ('graph', 'fence') if _target_input(declaration) else ('graph', 'target', 'fence')
        if any(key in args for key in reserved):
            raise ValueError('the batch carries the graph and fence; its calls carry neither')
        result = Result()
        self.calls.append({'op': name, 'args': args})
        self.results.append(result)
        if self.live:
            reply = self.client.reply('graph.batch', {'graph': self.graph,
                'fence': self.fence, 'calls': self.calls, 'dry_run': True})
            self.changed = reply['result']['changed']
            return reply['result']['results'][-1]
        return result

    def __enter__(self):
        if self._state != 'new':
            raise RuntimeError('a batch can be entered only once')
        self.client._refresh()
        self.graph = self.client._graph(self.graph)
        self._state = 'open'
        return self

    def __exit__(self, kind, error, traceback):
        self._state = 'closed'
        if kind is not None:
            return False
        args = {'graph': self.graph, 'fence': self.fence, 'calls': self.calls}
        self.reply = self.client.reply('graph.batch', args)
        values = self.reply['result']['results']
        if len(values) != len(self.results):
            from cardo.wire import ProtocolViolation
            raise ProtocolViolation('batch results do not match the queued calls')
        for result, value in zip(self.results, values):
            result._value, result._ready = value, True
        return False
