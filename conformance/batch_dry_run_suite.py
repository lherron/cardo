#!/usr/bin/env python3
"""Batch dry-run acceptance against real protocol 3 directory kernels."""
import argparse
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile


def scenario(bindir, package, gates=(1, 2, 4), installed=False):
    sys.path.insert(0, str(package))
    import cardo
    from cardo.wire import Refused
    root = Path(tempfile.mkdtemp(prefix='cbd-', dir='/tmp'))
    directory = root / 'author'
    (directory / 'types').mkdir(parents=True)
    (directory / 'app.json').write_text(json.dumps({'name': 'author', 'graphs': [{'graph': 'items'}]}))
    (directory / 'types/item.json').write_text(json.dumps({'name': 'author.item', 'description': 'An item.',
        'payload': {'kind': 'object', 'fields': {'label': {'kind': 'string'}}, 'required': ['label']}}))
    (directory / 'operations').mkdir()
    (directory / 'operations/label.py').write_text('''
from cardo import Graph, operation
@operation('author.label')
def label(graph: Graph, source: str) -> dict:
    """Read and update the candidate.

    :param source: The node to label.
    """
    node = graph.get(source)
    return graph.propose([{'patch': {'id': source, 'set': {'label': node['label'] + '!'}}}],
                         value={'label': node['label']})
''')
    env = {k: v for k, v in os.environ.items() if not k.startswith(('CARDO_PYTHON', 'CARDO_PROOF_'))}
    if not installed:
        env.update(CARDO_PYTHON=sys.executable, CARDO_PYTHON_PACKAGE=str(package))
    log = open(root / 'host.log', 'w')
    host = subprocess.Popen([str(bindir / 'cardo'), 'serve', str(directory), '--root', str(root)],
                            env=env, stdout=subprocess.PIPE, stderr=log, text=True)
    clients = []
    results = {}
    try:
        assert select.select([host.stdout], [], [], 120)[0], 'HARNESS: host startup deadline'
        line = host.stdout.readline()
        assert line, 'HARNESS: host startup: ' + (root / 'host.log').read_text()
        assert json.loads(line)['status'] == 'serving', line
        a = cardo.mount('author/items', root=root)
        b = cardo.mount('author/items', root=root)
        clients.extend([a, b])
        def call(op, **args):
            return {'op': op, 'args': args}
        calls = [call('node.set', id='one', type='author.item', payload={'label': 'first'}),
                 call('node.patch', id='one', set={'label': 'last'}),
                 call('node.set', id='two', type='author.item', payload={'label': 'second'})]
        def batch(client, fence, calls, dry=False):
            return client._raw('graph.batch', {'graph': 'items', 'target': {'fence': fence},
                                              'calls': calls, **({'dry_run': True} if dry else {})})
        for gate in gates:
            if gate == 1:
                fence = a.query().fence
                batch(a, fence, [call('node.set', id=id, type='author.item', payload={'label': id})
                                 for id in ('existing', 'remove')])
            before = a.query()
            if gate == 1:
                calls += [call('author.label', source='one'),
                          call('node.patch', id='existing', set={'label': 'updated'}),
                          call('node.remove', id='remove')]
                snapshot = a.call('graph.query', {'graph': 'items'})
                record = json.loads(next((root / 'run/cardo/kernels').glob('*.json')).read_text())
                events = socket.socket(socket.AF_UNIX)
                events.connect(record['socket'])
                events.sendall((json.dumps({'id': 1, 'op': 'events.subscribe', 'args': {
                    'graphs': ['items'], 'after': snapshot['cursor']}}) + '\n').encode())
                stream = events.makefile('rb')
                assert json.loads(stream.readline())['ok'], 'HARNESS: event subscription'
                try:
                    dry = batch(a, before.fence, calls, True)
                except Refused as error:
                    raise AssertionError('gate 1: dry run succeeds: ' + str(error)) from error
                after = a.query()
                assert after.fence == before.fence and 'receipt' not in dry, 'gate 1: dry run changes nothing'
                observed = a.call('graph.query', {'graph': 'items'})
                assert observed['rows'] == snapshot['rows'] and observed['fence'] == snapshot['fence'], 'gate 1: same query rows and fence'
                assert not select.select([events], [], [], 0.1)[0], 'gate 1: dry run emits no event'
                stream.close()
                events.close()
                committed = batch(a, before.fence, calls)
                rows = a.call('graph.inspect', {'graph': 'items'})['nodes']
                assert dry['result']['results'] == committed['result']['results'], 'gate 1: results equal commit'
                assert dry['result']['changed'] == {'created': [n for n in rows if n['id'] in ('one', 'two')],
                    'changed': [n for n in rows if n['id'] == 'existing'], 'deleted': ['remove']}, 'gate 1: changed equals committed difference'
                a.call('graph.undo', {'graph': 'items', 'target': {'fence': a.query().fence}})
                assert [n.id for n in a.query()] == [n.id for n in before], 'gate 1: dry run creates no undo step'
                with a.batch(fence=a.query().fence, live=True) as live:
                    live.ops.node_set(id='live', type='author.item', payload={'label': 'now'})
                    value = live.ops.author_label(source='live')
                    assert value == {'label': 'now'}, 'gate 1: live call answers immediately'
                    assert live.changed['created'][0]['payload']['label'] == 'now!', 'gate 1: live changed candidate'
                    assert a.get('live') is None, 'gate 1: live block has not committed'
                assert a.get('live')['label'] == 'now!', 'gate 1: live block commits'
                a.call('graph.undo', {'graph': 'items', 'target': {'fence': a.query().fence}})
                calls = calls[:3]
                cli = [str(bindir / 'cardo'), '--root', str(root), 'author/items']
                queried = subprocess.run(cli + ['query'], capture_output=True, text=True, check=True)
                token = json.loads(queried.stdout)['fence']
                file = root / 'calls.jsonl'
                file.write_text('\n'.join(json.dumps(c) for c in calls))
                preview = subprocess.run(cli + ['batch', str(file), '--fence', token, '--dry-run'],
                                         capture_output=True, text=True, check=True)
                assert 'receipt' not in json.loads(preview.stdout), 'gate 1: CLI dry run has no receipt'
                assert a.get('one') is None, 'gate 1: CLI dry run commits nothing'
            elif gate == 2:
                bad = calls[:1] + [call('node.patch', id='missing', set={'label': 'no'})]
                errors = []
                for dry in (True, False):
                    try:
                        batch(a, before.fence, bad, dry)
                    except Refused as error:
                        errors.append((error.code, error.message, error.details))
                assert len(errors) == 2 and errors[0] == errors[1] and errors[0][2]['call'] == {'index': 1, 'op': 'node.patch'}, 'gate 2: dry run answers committed refusal and call'
                assert a.query().fence == before.fence, 'gate 2: refusal changes nothing'
            elif gate == 4:
                try:
                    batch(a, before.fence, calls, True)
                except Refused as error:
                    raise AssertionError('gate 4: first dry run succeeds: ' + str(error)) from error
                batch(b, before.fence, calls)
                try:
                    batch(a, before.fence, calls, True)
                except Refused as error:
                    assert error.code == 'stale_revision', 'gate 4: interleaved commit refuses stale_revision'
                else:
                    raise AssertionError('gate 4: interleaved commit refuses stale_revision')
                a.call('graph.undo', {'graph': 'items', 'target': {'fence': a.query().fence}})
            results[str(gate)] = 'PASS'
            print(f'PASS gate {gate}', flush=True)
        return results
    finally:
        for client in clients:
            client.close()
        host.terminate()
        host.wait(timeout=15)
        log.close()


def cache_scenario(bindir, package, gates=(3, 4, 5, 6)):
    sys.path.insert(0, str(package))
    import cardo
    from cardo.wire import Refused
    results = {}
    for gate in gates:
        answers = []
        for disabled in ((False, True) if gate != 6 else (False,)):
            root = Path(tempfile.mkdtemp(prefix='cbc-', dir='/tmp'))
            log = open(root / 'host.log', 'w')
            host = subprocess.Popen([str(bindir / 'cardo-proof'), 'batch-fixture', '--root', str(root),
                                     *(['--cache-off'] if disabled else [])],
                                    stdout=subprocess.PIPE, stderr=log, text=True)
            client = None
            try:
                assert select.select([host.stdout], [], [], 120)[0], 'HARNESS: cache fixture startup deadline'
                line = host.stdout.readline()
                assert line, 'HARNESS: cache fixture startup: ' + (root / 'host.log').read_text()
                assert json.loads(line)['status'] == 'serving', line
                client = cardo.mount('batch-fixture/items', root=root)
                fence = client.query().fence
                def call(name, **args):
                    return {'op': 'batch-fixture.put', 'args': {'name': name, **args}}
                def batch(calls, dry=True):
                    return client.reply('graph.batch', {'graph': 'items', 'target': {'fence': fence},
                        'calls': calls, 'dry_run': dry})['result']
                def count():
                    return client.call('batch-fixture.count')
                if gate == 3:
                    calls = [call('a', reserve=True), call('b'), call('c')]
                    sequence = [batch(calls[:n]) for n in (1, 2, 3)]
                    sequence.append(batch(calls, False))
                    if not disabled:
                        assert count() == {'a': 1, 'b': 1, 'c': 1}, 'gate 3: each handler runs once per new call'
                    # Compare refusals on a fresh fence, including a repeated
                    # refusing preview: a refused request keeps no candidate.
                    fence = client.query().fence
                    for _ in range(2):
                        try:
                            batch([call('refusal', refuse=True)])
                        except Refused as error:
                            sequence.append({'code': error.code, 'message': error.message, 'details': error.details})
                        else:
                            raise AssertionError('gate 3: refusing dry run refuses')
                    assert count()['refusal'] == 2, 'gate 3: refusing previews keep nothing'
                    answers.append(sequence)
                elif gate == 4:
                    other = cardo.mount('batch-fixture/items', root=root)
                    try:
                        batch([call('stale')])
                        other.reply('graph.batch', {'graph': 'items', 'target': {'fence': fence},
                            'calls': [call('writer')]})
                        try:
                            batch([call('stale'), call('later')])
                        except Refused as error:
                            assert error.code == 'stale_revision', 'gate 4: cached and disabled stale fences refuse'
                        else:
                            raise AssertionError('gate 4: cached and disabled stale fences refuse')
                        answers.append('stale_revision')
                    finally:
                        other.close()
                elif gate == 5:
                    first = batch([call('minted')])
                    minted = first['changed']['created'][0]['id']
                    reserved = client.call('ids.provision', {'graph': 'items', 'count': 1, 'prefix': 'batch-fixture.item', 'target': {'fence': fence}})['ids']
                    assert reserved == [minted], 'HARNESS: provision reserves the preview id'
                    second = batch([call('minted')])
                    assert count()['minted'] == 2 and second['changed']['created'][0]['id'] != minted, 'gate 5: ids.provision invalidates the prefix'
                    other = cardo.mount('batch-fixture/items', root=root)
                    try:
                        for mode in ('command', 'batch'):
                            prior = second['changed']['created'][0]['id']
                            before_count = count()['minted']
                            reserving = call('refusing-writer', reserve=True,
                                             reserve_prefix='batch-fixture.item', refuse=True)
                            args = {'graph': 'items', 'target': {'fence': fence}}
                            try:
                                if mode == 'command':
                                    other.reply(reserving['op'], dict(args, **reserving['args']))
                                else:
                                    other.reply('graph.batch', dict(args, calls=[reserving]))
                            except Refused:
                                pass
                            else:
                                raise AssertionError('HARNESS: reserving writer refuses')
                            second = batch([call('minted')])
                            assert count()['minted'] == before_count + 1 and second['changed']['created'][0]['id'] != prior, 'gate 5: failed reserving write invalidates the prefix: ' + mode
                    finally:
                        other.close()
                    answers.append(second)
                else:
                    batch([call('slow-a', sleep_ms=1500)])
                    try:
                        batch([call('slow-a', sleep_ms=1500), call('slow-b', sleep_ms=1000)])
                    except Refused as error:
                        assert error.code == 'batch_timeout' and error.details['call']['index'] == 1, 'gate 6: resumed deadline charges prefix time'
                    else:
                        raise AssertionError('gate 6: resumed deadline charges prefix time')
                    assert count() == {'slow-a': 1, 'slow-b': 1}, 'gate 6: timeout resumes the kept prefix'
                    assert client.query().fence == fence, 'gate 6: timeout commits nothing'
            finally:
                if client:
                    client.close()
                host.terminate()
                host.wait(timeout=15)
                log.close()
        if gate != 6:
            assert answers[0] == answers[1], f'gate {gate}: cached and disabled answers agree'
        results[str(gate)] = 'PASS'
        print(f'PASS gate {gate}', flush=True)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, required=True)
    parser.add_argument('--package', type=Path, required=True)
    parser.add_argument('--gate', type=int, action='append')
    args = parser.parse_args()
    gates = args.gate or (1, 2, 3, 4, 5, 6)
    plain = [gate for gate in gates if gate in (1, 2, 4)]
    cached = [gate for gate in gates if gate in (3, 4, 5, 6)]
    if plain:
        scenario(args.bin_dir.resolve(), args.package.resolve(), plain)
    if cached:
        cache_scenario(args.bin_dir.resolve(), args.package.resolve(), cached)


if __name__ == '__main__':
    main()
