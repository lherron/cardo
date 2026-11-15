"""Live discovery green/red claims, driven against real directory programs.

No timing windows: the kernel's ready line, registry/restart events, and a
FIFO import barrier determine every step. Socket/select timeouts bound failure.
"""
import json
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading

from reload_suite import Wire, save

PROGRAM = '''
    import os
    from pathlib import Path
    from cardo import operation
    # The warm replacement is held before it declares anything.
    base = Path(__file__).parent
    if (base / 'hold').exists():
        with open(base / 'entered', 'w') as ready:
            ready.write('importing\\n')
        with open(base / 'release') as release:
            release.readline()

    @operation('live.echo', graph=None, effect='read', example={'text': 'hello'}, replaces=['live.old_echo'])
    def echo(text: str) -> dict:
        """Echo text from the current program.

        :param text: The text to echo.
        """
        return {'text': text, 'pid': os.getpid()}

    @operation('live.die', graph=None, effect='read')
    def die() -> dict:
        """Exit this incarnation during a call."""
        os._exit(42)

    def main(p):
        while True:
            p.wait(1)
'''

HANDLER = '''
    import os
    from cardo import operation
    @operation('live.handler', graph=None, effect='read')
    def handler() -> dict:
        """Answer from the independent handler process."""
        return {'pid': os.getpid()}
'''


class Proxy:
    """Break the client-visible wire, leaving the real kernel unchanged."""
    def __init__(self, upstream, path, mode):
        self.upstream, self.path, self.mode = upstream, path, mode
        self.warm = False
        self.generation = None
        self.requests = []
        self.listener = socket.socket(socket.AF_UNIX)
        self.listener.bind(str(path))
        self.listener.listen()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        try:
            while True:
                client, _ = self.listener.accept()
                threading.Thread(target=self._connection, args=(client,), daemon=True).start()
        except OSError:
            pass

    def _connection(self, client):
        try:
            with client, socket.socket(socket.AF_UNIX) as peer:
                peer.connect(self.upstream)
                with client.makefile('rw') as source, peer.makefile('rw') as target:
                    for line in source:
                        request = json.loads(line)
                        self.requests.append(request)
                        target.write(line)
                        target.flush()
                        reply = json.loads(target.readline())
                        if self.mode == 'client':
                            if self.generation is None:
                                self.generation = reply.get('generation')
                            if 'generation' in reply:
                                reply['generation'] = self.generation
                        if request['op'] == 'registry.discover' and reply.get('ok'):
                            result = reply['result']
                            if self.mode == 'start' or self.mode == 'warm' and self.warm:
                                result['operations'] = [op for op in result.get('operations', [])
                                                        if op['provider'] != 'live.worker']
                        source.write(json.dumps(reply) + '\n')
                        source.flush()
        except (OSError, ValueError):
            pass

    def close(self):
        self.listener.close()


def run(suite, claim, broken=False):
    sys.path.insert(0, suite.env['CARDO_PROOF_PACKAGE_DIR'])
    from cardo import mount
    root = Path(tempfile.mkdtemp(prefix='c42-', dir='/tmp'))
    directory = root / 'src'
    save(directory / 'app.json', '{"name":"live"}')
    save(directory / 'operations/handler.py', HANDLER)
    save(directory / 'programs/worker.py', PROGRAM)
    err = open(root / 'stderr', 'w')
    kernel = subprocess.Popen([str(suite.binary), 'serve', '--protocol', '3', '--root', str(root)],
                              env=suite.env, stdout=subprocess.PIPE, stderr=err, text=True)
    events = raw = client = proxy = None
    try:
        assert select.select([kernel.stdout], [], [], 30)[0], 'discovery setup: kernel ready line'
        ready = json.loads(kernel.stdout.readline())
        path = ready['socket']
        events, raw = Wire(path), Wire(path)
        events.ok('events.subscribe')
        raw.ok('kernel.load', {'path': str(directory)})
        # The directory provider and then its program provider each change
        # the registry. No other writer touches this scratch kernel.
        events.event('registry.changed')
        events.event('registry.changed')
        proxy = Proxy(path, root / 'p.sock', claim if broken else None)
        client = mount(socket=proxy.path)
        if claim == 'start':
            assert 'live.echo' in client.operations, 'discovery start: contribution is declared'
            assert client.operations['live.echo']['provider'] == 'live.worker', 'discovery start: stable provider name'
            assert client.ops.live_echo(text='hi')['text'] == 'hi', 'discovery start: contribution answers'
            assert client.ops.live_echo.__doc__, 'discovery start: attributes have docstrings'
            assert client.operations['live.echo']['replaces'] == ['live.old_echo'], 'discovery start: replacement metadata published'
            try:
                client.call('live.old_echo', {'text': 'old'})
            except client.errors.UnknownOperation as error:
                assert any('live.echo' in v.get('fix', '') for v in error.details['violations']), \
                    'discovery start: missing operation names declared successor'
            else:
                raise AssertionError('discovery start: replaced operation must refuse')
            # A retired name cannot still be live or have two successors.
            for source in (HANDLER.replace('live.handler', 'live.old_echo'),
                           HANDLER.replace('live.handler', 'live.successor').replace(
                               "effect='read')", "effect='read', replaces=['live.old_echo'])")):
                save(directory / 'operations/collision.py', source)
                refused = events.event('registry.reloaded')
                assert refused['detail']['outcome'] == 'refused' and any(
                    v['rule'] in ('replacement_live', 'replacement_duplicate')
                    for v in refused['detail']['violations']), \
                    'discovery start: ambiguous replacement refuses activation'
            sent = len(proxy.requests)
            try:
                client.ops.live_echo(text=13)
            except ValueError:
                pass
            else:
                raise AssertionError('discovery start: arguments checked before sending')
            assert len(proxy.requests) == sent, 'discovery start: invalid argument sends nothing'
            try:
                client.call('live.echo', {'text': 'x', 'extra': True})
            except ValueError:
                pass
            else:
                raise AssertionError('discovery start: closed input checked')
            try:
                client.call('graph.inspect', {'graph': 'absent'})
            except client.errors.GraphUnknown as error:
                assert error.code == 'graph_unknown', 'discovery start: refusal class is discovered'
            else:
                raise AssertionError('discovery start: expected named refusal')
        elif claim == 'warm':
            first = client.ops.live_echo(text='before')
            handler = client.ops.live_handler()
            # Import signals that the replacement is alive but cannot yet
            # contribute. This holds the unavailable interval open.
            for fifo in ('entered', 'release'):
                os.mkfifo(directory / 'programs' / fifo)
            entered = os.open(directory / 'programs/entered', os.O_RDWR | os.O_NONBLOCK)
            release = os.open(directory / 'programs/release', os.O_RDWR)
            try:
                (directory / 'programs/hold').touch()
                save(directory / 'programs/worker.py', PROGRAM + '\n    # replacement\n')
                assert select.select([entered], [], [], 30)[0], 'discovery warm setup: replacement importing'
                os.read(entered, 128)
                unavailable = raw.call('live.echo', {'text': 'during'})
                assert unavailable.get('error', {}).get('code') == 'program_unavailable', \
                    f'discovery warm: unavailable during restart: {unavailable}'
                during = raw.ok('registry.discover')
                assert any(o['name'] == 'live.echo' for o in during['operations']), \
                    'discovery warm: declarations survive the unavailable interval'
                assert raw.ok('live.handler') == handler, 'discovery warm: handler answers throughout on same pid'
                os.write(release, b'go\n')
                event = events.event('program.restarted')
            finally:
                os.close(entered)
                os.close(release)
            assert event['detail']['previous_pid'] == first['pid'], 'discovery warm: event names old incarnation'
            proxy.warm = True
            discovered = client.call('registry.discover')
            assert any(o['name'] == 'live.echo' for o in discovered['operations']), \
                'discovery warm: restarted program operations remain in discovery'
            second = client.ops.live_echo(text='after')
            assert second['pid'] != first['pid'], 'discovery warm: replacement answers'
            assert client.ops.live_handler() == handler, 'discovery warm: handler stays independent'
            # Also prove a crash, not only the intentional warm stop.
            (directory / 'programs/hold').unlink()
            crashed = raw.call('live.die')
            assert crashed.get('error', {}).get('code') == 'program_unavailable', 'discovery warm: killed program unavailable'
            unavailable = raw.call('live.echo', {'text': 'backoff'})
            assert unavailable.get('error', {}).get('code') == 'program_unavailable', 'discovery warm: unavailable in crash backoff'
            events.event('registry.changed')  # crash replacement contribution
            third = raw.ok('live.echo', {'text': 'recovered'})
            assert third['pid'] != second['pid'], 'discovery warm: crash replacement answers'
        elif claim == 'client':
            before = client.generation
            save(directory / 'operations/more.py', HANDLER.replace('live.handler', 'live.more').replace('def handler()', 'def more()'))
            events.event('registry.reloaded')
            client.call('kernel.status')  # this answer carries the move
            tools = client.tools()      # refresh since=before, before another call
            assert any(t['name'] == 'live.more' for t in tools), 'discovery client: refreshes after generation move'
            assert client.generation > before, 'discovery client: tracks new generation'
            assert any(r['op'] == 'registry.discover' and r['args'] == {'since': before}
                       for r in proxy.requests), 'discovery client: refresh requests since previous generation'
        elif claim == 'tools':
            tools = client.tools()
            if broken:
                tools[0]['input_schema'] = {'type': 'object', 'properties': {}, 'required': ['missing']}
            names = {o['name'] for o in client.discovery['operations']}
            assert {t['name'] for t in tools} == names, 'discovery tools: every declared operation'
            for tool in tools:
                assert set(tool) == {'name', 'description', 'input_schema'}, 'discovery tools: exact tool keys'
                declaration = client.operations[tool['name']]['input']
                if declaration['kind'] == 'object':
                    assert set(tool['input_schema']['properties']) == set(declaration.get('fields', {})) \
                        and tool['input_schema']['required'] == declaration.get('required', []), \
                        'discovery tools: required and properties match declaration'
            # Every schema kind, including kinds a future kernel may publish.
            from cardo.schema import json_schema
            for schema in ({'kind': 'map', 'values': {'kind': 'integer'}}, {'kind': 'address'},
                           {'kind': 'file_in'}, {'kind': 'file_out'}):
                converted = json_schema(schema)
                assert converted['type'] == 'object', 'discovery tools: map/address/file are JSON Schema objects'
        return {'green': 'PASS'}
    finally:
        if client: client.close()
        if raw: raw.close()
        if events: events.close()
        if proxy: proxy.close()
        kernel.terminate()
        kernel.wait(timeout=15)
        err.close()
