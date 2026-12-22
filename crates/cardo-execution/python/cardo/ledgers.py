"""Narrow managed-ledger access for module handlers and programs."""
import json
from cardo import local

class Ledger:
    """One of a module's managed ledgers, by name."""

    def __init__(self, config, name):
        self._config, self.name = config, name

    def _call(self, op, **args):
        from cardo.handlers import Refusal
        if not self._config:
            raise Refusal('ledger_unavailable', 'this context has no ledger access',
                          'declare a ledger and use an unfenced handler, long operation or program')
        request = {**self._config, 'name': self.name, 'op': op, **args}
        with local.connect(request.pop('socket')) as stream:
            stream.sendall((json.dumps(request, allow_nan=False)+'\n').encode())
            with stream.makefile('rb') as source:
                reply = json.loads(source.readline())
        if not reply['ok']:
            error = reply['error']
            from cardo.wire import Refused
            violations = error.get('violations') or [{
                'path': self.name, 'rule': error['code'], 'message': error['message'],
                'fix': error['fix'],
            }]
            raise Refused(error['message'], {'violations': violations, 'fix': error['fix']},
                          code=error['code'])
        return reply['result']

    def append(self, row):
        """Validate and durably append one row; return its {incarnation, seq} cursor."""
        return self._call('append', row=row)

    def read(self, after=None, limit=256):
        """Return {rows: [{cursor, row}], cursor}; after is exclusive."""
        return self._call('read', after=after, limit=limit)
