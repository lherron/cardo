#!/usr/bin/env python3
"""Type-change conformance: refused generation, complete rewrite, one undo step.
Every wait is for a ready line or registry.reloaded event. Break modes model a
refused type change publishing a generation, a partial rewrite, and a split
history commit. Each must fail its own assertion under --prove-red.
"""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from reload_suite import Wire, save

HERE = Path(__file__).resolve().parent
CLAIMS = {
    'migration_generation': 'a refused type change keeps its generation and nodes',
    'migration_partial': 'every old node is rewritten in one graph revision',
    'migration_history': 'one undo restores every old payload and version',
}


def run(binary, root, mode=None):
    root = Path(root)
    root.mkdir(parents=True)
    log = open(root/'host.log', 'w')
    host = subprocess.Popen([str(binary), 'serve', '--protocol', '3', '--root', str(root)],
                            stdout=subprocess.PIPE, stderr=log, text=True)
    proxy = None
    try:
        ready = json.loads(host.stdout.readline())
        path = ready['socket']
        graded = path
        if mode:
            graded = str(root/'proxy.sock')
            proxy = subprocess.Popen([sys.executable, str(HERE/'break_proxy.py'), '--listen', graded,
                '--upstream', path, '--protocol', '3', '--mode', mode, '--write-op', 'node.set'],
                stdout=subprocess.PIPE, stderr=log, text=True)
            assert json.loads(proxy.stdout.readline())['status'] == 'serving'
        w = Wire(graded)
        events = Wire(path)
        events.ok('events.subscribe', {'kinds': ['registry.reloaded']})
        d = root/'src/mg'
        save(str(d/'app.json'), json.dumps({'name': 'mg', 'graphs': [{'graph': 'mg'}]}))
        kind = {'name': 'mg.note', 'schema_version': 1, 'description': 'A migrating note.',
                'payload': {'kind': 'object', 'fields': {'title': {'kind': 'string', 'description': 'Title.'}},
                            'required': ['title']}}
        save(str(d/'types/note.json'), json.dumps(kind))
        w.ok('kernel.load', {'path': str(d)})
        head = w.ok('graph.inspect', {'graph': 'mg'})
        for id in ('one', 'two'):
            target = {'fence': {'kind': 'whole_graph', 'graph': 'mg', 'session': head['session'], 'revision': head['revision']}}
            w.ok('node.set', {'id': id, 'type': 'mg.note', 'payload': {'title': id}, 'target': target})
            head = w.ok('graph.inspect', {'graph': 'mg'})
        generation = w.ok('kernel.status')['generation']
        kind['payload']['fields']['summary'] = {'kind': 'string', 'description': 'Summary.'}
        kind['payload']['required'].append('summary')
        save(str(d/'types/note.json'), json.dumps(kind))
        events.event('registry.reloaded')
        status = w.ok('kernel.status')
        after = w.ok('graph.inspect', {'graph': 'mg'})
        assert status['generation'] == generation and after['nodes'] == head['nodes'], CLAIMS['migration_generation']
        print('PASS ' + CLAIMS['migration_generation'], flush=True)
        if mode == 'migration_generation':
            raise AssertionError('generation break did not break its assertion')
        save(str(d/'migrations/note.py'), '''
            from cardo import migration
            @migration("mg.note", from_version=1)
            def note(payload: dict) -> dict:
                payload["summary"] = payload["title"]
                return payload
        ''')
        events.event('registry.reloaded')
        kind['schema_version'] = 2
        save(str(d/'types/note.json'), json.dumps(kind))
        events.event('registry.reloaded')
        rewritten = w.ok('graph.inspect', {'graph': 'mg'})
        assert rewritten['revision'] == head['revision']+1 and len(rewritten['nodes']) == 2 and all(
            n['schema_version'] == 2 and n['payload']['summary'] == n['payload']['title']
            for n in rewritten['nodes']), CLAIMS['migration_partial']
        print('PASS ' + CLAIMS['migration_partial'], flush=True)
        target = {'fence': {'kind': 'whole_graph', 'graph': 'mg', 'session': rewritten['session'], 'revision': rewritten['revision']}}
        w.ok('graph.undo', {'target': target})
        undone = w.ok('graph.inspect', {'graph': 'mg'})
        assert len(undone['nodes']) == 2 and all(n['schema_version'] == 1 and 'summary' not in n['payload']
                                               for n in undone['nodes']), CLAIMS['migration_history']
        print('PASS ' + CLAIMS['migration_history'], flush=True)
        Wire(path).ok('kernel.stop')
        host.wait(timeout=30)
    finally:
        if proxy:
            proxy.terminate(); proxy.wait(timeout=10)
        if host.poll() is None:
            host.terminate(); host.wait(timeout=30)
        log.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary', required=True, type=Path)
    p.add_argument('--workdir', type=Path)
    p.add_argument('--prove-red', action='store_true')
    p.add_argument('--log-dir', type=Path)
    a = p.parse_args()
    root = a.workdir or Path(tempfile.mkdtemp(prefix='mg-', dir='/tmp'))
    shutil.rmtree(root, ignore_errors=True)
    run(a.binary, root/'g')
    if a.prove_red:
        for mode, claim in CLAIMS.items():
            try:
                run(a.binary, root/mode[-7:], mode)
            except AssertionError as e:
                assert str(e) == claim, f'{mode} failed outside its assertion: {e}'
                print(f'PASS red {mode}: {e}', flush=True)
                if a.log_dir:
                    a.log_dir.mkdir(parents=True, exist_ok=True)
                    (a.log_dir/(mode+'.red.log')).write_text(str(e)+'\n')
            else:
                raise AssertionError(f'{mode} stayed green')

if __name__ == '__main__':
    main()
