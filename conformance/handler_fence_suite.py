#!/usr/bin/env python3
"""A caller's fence holds until a module's Python handler commits (wire v3 §5).

Another client writes a node the handler never read, while the handler runs.
The handler and this suite signal each other through files, so the write always
lands in between.
"""
import argparse
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import threading
import time

HANDLER = '''
from pathlib import Path
import time
from cardo import Graph, operation

@operation('author.add')
def add(graph: Graph, id: str, gate: str, propose: bool) -> str:
    """Add an item, once the gate opens.

    :param id: The new item's id.
    :param gate: A path. The handler makes PATH.running, then waits for PATH.go.
    :param propose: False to add nothing.
    """
    Path(gate + '.running').touch()
    end = time.monotonic() + 2.5
    while not Path(gate + '.go').exists():
        assert time.monotonic() < end, 'the gate never opened'
        time.sleep(0.01)
    edits = [{'set': {'id': id, 'type': 'author.item', 'payload': {'label': id}}}]
    return graph.propose(edits if propose else [], value=id)
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, required=True)
    parser.add_argument('--package', type=Path, required=True)
    args = parser.parse_args()
    sys.path.insert(0, str(args.package.resolve()))
    import cardo
    from cardo.wire import Refused
    with tempfile.TemporaryDirectory(prefix='chf-', dir='/tmp') as scratch:
        root = Path(scratch)
        module = root / 'author'
        (module / 'types').mkdir(parents=True)
        (module / 'operations').mkdir()
        (module / 'app.json').write_text(json.dumps({'name': 'author', 'graphs': [{'graph': 'items'}]}))
        (module / 'types/item.json').write_text(json.dumps({'name': 'author.item', 'description': 'An item.',
            'payload': {'kind': 'object', 'fields': {'label': {'kind': 'string'}}, 'required': ['label']}}))
        (module / 'operations/add.py').write_text(HANDLER)
        env = {k: v for k, v in os.environ.items() if not k.startswith(('CARDO_PYTHON', 'CARDO_PROOF_'))}
        env.update(CARDO_PYTHON=sys.executable, CARDO_PYTHON_PACKAGE=str(args.package.resolve()))
        with open(root / 'host.log', 'w') as log:
            host = subprocess.Popen([str(args.bin_dir.resolve() / 'cardo'), 'serve', str(module), '--root', str(root)],
                                    env=env, stdout=subprocess.PIPE, stderr=log, text=True)
        try:
            assert select.select([host.stdout], [], [], 120)[0], 'HARNESS: host startup deadline'
            line = host.stdout.readline()
            assert line, 'HARNESS: host startup: ' + (root / 'host.log').read_text()
            slow = cardo.mount('author/items', root=root)
            other = cardo.mount('author/items', root=root)

            def fence():
                return other.call('graph.query', {'graph': 'items'})['fence']

            def ids():
                return {n.id for n in other.query()}

            def race(name, fence, propose=True):
                """The slow call's answer or refusal, after another commit landed inside it."""
                gate = root / name
                out = []

                def call():
                    try:
                        out.append(slow._raw('author.add', {'graph': 'items', 'id': name, 'gate': str(gate),
                                                            'propose': propose, 'target': {'fence': fence}}))
                    except Refused as error:
                        out.append(error)
                thread = threading.Thread(target=call)
                thread.start()
                end = time.monotonic() + 20
                while not Path(f'{gate}.running').exists():
                    assert time.monotonic() < end and not out, f'HARNESS: the handler never ran: {out}'
                    time.sleep(0.01)
                other._raw('node.set', {'graph': 'items', 'id': 'other-' + name, 'type': 'author.item',
                                        'payload': {'label': 'other'}, 'target': {'fence': other.query().fence}})
                Path(f'{gate}.go').touch()
                thread.join(20)
                assert out, 'HARNESS: the slow call never answered'
                return out[0]

            seen = fence()
            answer = race('whole', seen)
            assert getattr(answer, 'code', None) == 'stale_revision', \
                f'a whole-graph fence that went stale while the handler ran refuses stale_revision: {answer}'
            assert ids() == {'other-whole'}, f'the refused call changed nothing: {ids()}'
            print('PASS whole-graph fence', flush=True)

            narrow = {'kind': 'node_scoped', 'graph': 'items', 'session': seen['session'], 'reads': []}
            answer = race('narrow', narrow)
            assert not isinstance(answer, Refused), f'a node-scoped fence allows an unrelated commit: {answer}'
            assert answer['receipt']['fence'] == 'node_scoped' and 'narrow' in ids(), answer
            print('PASS node-scoped fence', flush=True)

            answer = race('nothing', fence(), propose=False)
            assert not isinstance(answer, Refused) and answer['result'] == 'nothing', \
                f'a handler that proposes nothing answers its value: {answer}'
            assert 'receipt' not in answer and 'nothing' not in ids(), answer
            print('PASS no proposal', flush=True)
            slow.close()
            other.close()
        finally:
            host.terminate()
            host.wait(timeout=15)


if __name__ == '__main__':
    main()
