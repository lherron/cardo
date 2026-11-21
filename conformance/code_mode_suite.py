#!/usr/bin/env python3
"""Code mode (lattice §5.7): real CLI scripts and directory Python batches.

The red class reorders the first batch's Python call before the node it
reads is created, breaking candidate visibility at the real wire door.
Standard library only. Standalone so installed acceptance can reuse it.
"""
import argparse
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
from types import SimpleNamespace


HANDLER = '''
from cardo import Graph, operation, Refusal
@operation('beta.copy')
def copy(graph: Graph, source: str, ctx) -> dict:
    """Copy the label from a node created earlier in this batch.

    :param source: The id whose label to copy.
    """
    node = graph.get(source)
    if node is None:
        raise Refusal('source_missing', 'source was not in the candidate', 'create the source before copying it')
    return graph.propose([{'patch': {'id': source, 'set': {'label': node['label'] + ' copied'}}}],
                         value={'copied': node['label'], 'caller': ctx.caller})

@operation('beta.labels', effect='read')
def labels(graph: Graph) -> dict:
    """Return labels using the same reads as the operator script."""
    rows = graph.query('beta.item', where={'label': {'exists': True}})
    return {'labels': [graph.get(n.id)['label'] for n in rows]}

@operation('beta.reject', effect='read', graph=None)
def reject():
    """Return a refusal the product can handle by class."""
    raise Refusal('edit_rejected', 'the edit was rejected', 'change the edit')
'''

SCRIPT = '''
import json
import cardo
with cardo.mount('alpha/items') as a, cardo.mount('beta/items', caller='batch-proof') as b:
    rows = a.query('alpha.item')
    assert rows.rows is rows and a.get(rows[0].id)['label'] == rows[0]['label']
    assert a.get('absent') is None
    assert b.card()['card'] and b.describe('beta.copy')['operation']['name'] == 'beta.copy'
    assert 'source' in b.ops.beta_copy.__doc__ and 'Arguments:' in b.ops.beta_copy.__doc__
    assert {'alpha', 'beta'} <= {m['name'] for m in cardo.mounts()}
    assert cardo.search('copy')['matches']
    before = b.query()
    ids = b.ids(2)
    with b.batch(fence=before.fence) as batch:
        batch.ops.node_set(id=ids[0], type='beta.item', payload={'label': rows[0]['label']})
        copied = batch.ops.beta_copy(source=ids[0])
        batch.ops.node_set(id=ids[1], type='beta.item', payload={'label': 'second'})
        try:
            copied.value
        except RuntimeError:
            pass
        else:
            raise AssertionError('placeholder resolved before sending')
    assert copied.value == {'copied': 'from alpha', 'caller': 'batch-proof'}
    print(json.dumps({'copied': copied.value, 'receipt': batch.reply['receipt'], 'ids': ids}))
'''


READ_SCRIPT = """
import json
import cardo
with cardo.mount('beta/items') as graph:
    rows = graph.query('beta.item', where={'label': {'exists': True}})
    print(json.dumps({'labels': [graph.get(n.id)['label'] for n in rows]}))
"""


class Proxy:
    def __init__(self, upstream, path):
        self.upstream, self.path = upstream, str(path)
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.bind(self.path)
        self.socket.listen()
        self.stopped = False
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while not self.stopped:
            try:
                client, _ = self.socket.accept()
            except OSError:
                return
            threading.Thread(target=self.connection, args=(client,), daemon=True).start()

    def connection(self, client):
        try:
            with client, socket.socket(socket.AF_UNIX) as peer:
                peer.connect(self.upstream)
                with client.makefile('rw') as source, peer.makefile('rw') as target:
                    for line in source:
                        request = json.loads(line)
                        if request['op'] == 'graph.batch':
                            calls = request['args']['calls']
                            if len(calls) > 1 and calls[1]['op'] == 'beta.copy':
                                calls[0], calls[1] = calls[1], calls[0]
                        target.write(json.dumps(request) + '\n')
                        target.flush()
                        source.write(target.readline())
                        source.flush()
        except (OSError, ValueError):
            pass

    def close(self):
        self.stopped = True
        self.socket.close()


def mount_error_table(cardo, root):
    from cardo.wire import Refused

    class ProductRejected(Refused):
        code = 'edit_rejected'

    table = SimpleNamespace(ERRORS={ProductRejected.code: ProductRejected})
    with cardo.mount('beta', root=root, table=table) as client:
        fallback = client.errors.UnknownOperation

        def check_refusals():
            assert client.errors.EditRejected is client.errors.edit_rejected is ProductRejected
            assert client.errors.UnknownOperation is fallback
            for operation, cls in [('beta.reject', ProductRejected), ('beta.absent', fallback)]:
                try:
                    client.call(operation)
                except Refused as error:
                    assert type(error) is cls, error
                    assert error.code == cls.code and error.request_id is not None, error
                else:
                    raise AssertionError(f'{operation} did not refuse')

        check_refusals()
        generation = client.generation
        operations = root / 'beta/operations'
        (operations / 'added.tmp').write_text(
            "from cardo import operation\n"
            "@operation('beta.added', effect='read', graph=None)\n"
            "def added():\n"
            '    """Return proof of the refreshed catalogue."""\n'
            "    return {}\n"
        )
        (operations / 'added.tmp').rename(operations / 'added.py')
        deadline = time.monotonic() + 15
        while client.call('kernel.status')['generation'] == generation:
            assert time.monotonic() < deadline, 'mount test: catalogue did not reload'
            time.sleep(0.05)
        assert client.call('beta.added') == {} and client.generation != generation
        client.close()
        check_refusals()


def scenario(bindir, package, *, broken=False, work=None, installed=False):
    sys.path.insert(0, str(package))
    import cardo
    root = Path(tempfile.mkdtemp(prefix='c47-', dir=work or '/tmp'))
    env = {k: v for k, v in os.environ.items() if not k.startswith(('CARDO_PYTHON', 'CARDO_PROOF_'))}
    # Explicit package is selected by the caller. Installed acceptance passes
    # the installed path; the development gate passes its build-tree path.
    env['PYTHONPATH'] = str(package)
    if not installed:
        env.update(CARDO_PYTHON=sys.executable, CARDO_PYTHON_PACKAGE=str(package))
    assert Path(cardo.__file__).resolve().is_relative_to(package), cardo.__file__
    children, clients, proxies = [], [], []
    cli = str(bindir / 'cardo')
    evidence = {'root': str(root), 'package': str(Path(cardo.__file__).resolve())}

    def run(source, *flags, file=False):
        args = [cli, '--root', str(root), 'run', *flags]
        if file:
            script = root / 'operator.py'
            script.write_text(textwrap.dedent(source).lstrip())
            args.append(str(script))
            return subprocess.run(args, env=env, capture_output=True, text=True, timeout=30)
        return subprocess.run(args + ['-'], input=textwrap.dedent(source).lstrip(), env=env,
                              capture_output=True, text=True, timeout=30)

    def start(name):
        directory = root / name
        (directory / 'types').mkdir(parents=True)
        (directory / 'app.json').write_text(json.dumps({'name': name, 'graphs': [{'graph': 'items'}]}))
        (directory / 'types/item.json').write_text(json.dumps({'name': name + '.item', 'description': 'An item.',
            'payload': {'kind': 'object', 'fields': {'label': {'kind': 'string'}}, 'required': ['label']}}))
        if name == 'beta':
            (directory / 'operations').mkdir()
            (directory / 'operations/copy.py').write_text(textwrap.dedent(HANDLER).lstrip())
        log = open(root / (name + '.log'), 'w')
        process = subprocess.Popen([cli, 'serve', str(directory), '--root', str(root)], env=env,
                                   stdout=subprocess.PIPE, stderr=log, text=True)
        children.append((process, log))
        assert select.select([process.stdout], [], [], 30)[0], 'code mode setup: kernel ready'
        line = process.stdout.readline()
        assert line, f'code mode setup: {name}: {(root / (name + ".log")).read_text()}'
        ready = json.loads(line)
        assert ready['status'] == 'serving', ready
        client = cardo.mount(name + '/items', root=root)
        clients.append(client)
        return client

    try:
        alpha, beta = start('alpha'), start('beta')
        before = alpha.query()
        alpha.call('node.set', {'graph': 'items', 'target': {'fence': before.fence},
                               'id': 'seed', 'type': 'alpha.item', 'payload': {'label': 'from alpha'}})
        if broken:
            record_path = next(p for p in (root / 'run/cardo/kernels').glob('*.json')
                               if json.loads(p.read_text())['name'] == 'beta')
            record = json.loads(record_path.read_text())
            proxy = Proxy(record['socket'], root / 'p.sock')
            proxies.append(proxy)
            # Registry liveness checks the real held lock beside the socket.
            os.symlink(record['socket'] + '.lock', proxy.path + '.lock')
            record['socket'] = proxy.path
            record_path.write_text(json.dumps(record))
        result = run(SCRIPT, file=True)
        if broken:
            assert result.returncode == 1 and 'source_missing' in result.stderr, 'red setup: expected missing candidate source: ' + result.stderr
        assert result.returncode == 0, 'code mode: later Python call reads earlier node: ' + result.stderr
        mount_error_table(cardo, root)
        evidence['error_table'] = 'product and generated classes survive catalogue refresh and reconnect'
        receipt = json.loads(result.stdout)
        assert receipt['receipt']['revision_after'] == receipt['receipt']['revision_before'] + 1
        assert len(receipt['receipt']['created']) == 2 and receipt['copied'] == {'copied': 'from alpha', 'caller': 'batch-proof'}
        read = beta.query('beta.item')
        assert sorted(n['label'] for n in read) == ['from alpha copied', 'second']
        # The exact read body used in the script is now a declared handler.
        read_script = run(READ_SCRIPT)
        assert read_script.returncode == 0, read_script.stderr
        direct = json.loads(read_script.stdout)
        assert beta.call('beta.labels', {'graph': 'items'}) == direct, 'code mode: script reads promoted to handler'
        evidence['promoted'] = direct
        beta.call('graph.undo', {'graph': 'items', 'target': {'fence': read.fence}})
        assert beta.query() == [], 'code mode: one undo restores every batch edit'
        evidence['gate3'] = receipt

        # Third call refuses; no revision or node from earlier calls survives.
        before = beta.query()
        result = run('''
            import cardo
            with cardo.mount('beta/items', caller='batch-proof') as b:
                with b.batch(fence=b.query().fence) as batch:
                    batch.ops.node_set(id='refused', type='beta.item', payload={'label': 'one'})
                    batch.ops.beta_copy(source='refused')
                    batch.ops.node_patch(id='missing', set={'label': 'fail'})
        ''')
        assert result.returncode == 1 and '-- fix:' in result.stderr, result
        runs = root / 'run/cardo/runs'
        last = sorted(runs.glob('run-*'))[-1]
        # Transcript includes the kernel refusal, including its exact call index.
        replies = [json.loads(line) for p in (last / 'wire').glob('*') for line in p.read_text().splitlines()]
        error = next(r['error'] for r in replies if r.get('ok') is False)
        assert error['details']['call'] == {'index': 2, 'op': 'node.patch'}, error
        after = beta.query()
        assert after == before and after.fence == before.fence, 'code mode: refused batch commits nothing'
        evidence['refused'] = error
        result = run('''
            import cardo
            with cardo.mount('beta/items', caller='batch-proof') as b:
                try:
                    with b.batch(fence=b.query().fence) as batch:
                        batch.ops.node_set(id='abandoned', type='beta.item', payload={'label': 'abandoned'})
                        raise ValueError('abandon')
                except ValueError:
                    pass
        ''')
        assert result.returncode == 0 and beta.query().fence == before.fence
        abandoned = sorted(runs.glob('run-*'))[-1]
        assert not any(json.loads(line).get('op') == 'graph.batch'
                       for p in (abandoned / 'wire').glob('*') for line in p.read_text().splitlines()), 'code mode: exception sends no batch'

        result = run("print('x' * 70000)", '--max-output', '64')
        assert result.returncode == 0 and '[output cut at 64 bytes;' in result.stdout and len(result.stdout) < 512
        capped = sorted(runs.glob('run-*'))[-1]
        assert len((capped / 'stdout').read_bytes()) == 70001
        assert (capped / 'script.py').read_text() == "print('x' * 70000)"
        result = run('while True: pass', '--timeout', '0.1')
        assert result.returncode == 3 and 'run_timeout' in result.stderr
        result = run("raise ValueError('uncaught-marker')")
        assert result.returncode == 4 and 'ValueError: uncaught-marker' in result.stderr
        # Seed completed runs instead of spending time executing 50 identical processes.
        for n in range(55):
            d = runs / f'run-{n:020d}-retention'
            d.mkdir()
            (d / 'lock').touch()
        assert run("print('retained')").returncode == 0
        assert len(list(runs.glob('run-*'))) == 50, 'code mode: retains 50 completed runs'
        evidence['bounds'] = 'cap keeps full output with exit 0; timeout 3; exception 4; retains 50'
        return evidence
    finally:
        for client in clients:
            client.close()
        for proxy in proxies:
            proxy.close()
        for process, log in children:
            process.terminate()
            process.wait(timeout=15)
            log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, required=True)
    parser.add_argument('--package', type=Path, required=True)
    parser.add_argument('--prove-red', action='store_true')
    args = parser.parse_args()
    try:
        result = scenario(args.bin_dir.resolve(), args.package.resolve(), broken=args.prove_red)
    except AssertionError as error:
        if args.prove_red and str(error).startswith('code mode: later Python call reads earlier node:'):
            print('RED code_mode: candidate-blind batch detected:', error)
            return 0
        raise
    if args.prove_red:
        raise AssertionError('NOT RED code_mode: candidate-blind batch was accepted')
    print('PASS code_mode', json.dumps(result))
    return 0


if __name__ == '__main__':
    sys.exit(main())
