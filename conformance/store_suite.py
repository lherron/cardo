#!/usr/bin/env python3
"""Durable-idempotency conformance: replay after a process restart never dispatches.
The red build's forget_call_rows break drops wire-call rows at open; this must
fail the same replay assertion, rather than startup or protocol setup.
"""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from harness import Red, Wire, check, wait_for


class Host:
    def __init__(self, binary, root, flags=(), env=None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.socket = self.root / 's'
        self.database = self.root / 'state/store-fixture/default.db'
        self.log = open(self.root / f'start-{time.monotonic_ns()}.log', 'w+')
        self.process = subprocess.Popen([str(binary), 'store-fixture', '--root', str(root),
                                         '--socket', str(self.socket), *flags],
                                        stdout=self.log, stderr=subprocess.STDOUT, env=env)

    def ready(self):
        def probe():
            if self.process.poll() is not None:
                self.log.seek(0)
                raise Red(f'store fixture exited: {self.log.read()}')
            try:
                wire = Wire(str(self.socket), timeout=2)
                wire.result('kernel.health')
                wire.close()
                return True
            except (OSError, Red):
                return False
        try:
            wait_for(probe, 15, 'managed-store fixture serves')
        except BaseException:
            self.stop(kill=True)
            raise
        return self

    def wire(self):
        return Wire(str(self.socket), timeout=15)

    def sql(self, sql, params=()):
        with sqlite3.connect(self.database) as conn:
            return conn.execute(sql, params).fetchall()

    def stop(self, kill=False):
        if self.process.poll() is None:
            self.process.kill() if kill else self.process.terminate()
        self.process.wait(timeout=15)
        self.log.close()


def durable_idempotency(binary, root, env=None):
    host = Host(binary, root, env=env).ready()
    try:
        wire = host.wire()
        first = wire.result('store.effect', {'key': 'replay'})
        check(first == {'runs': 1}, 'first call executes once', first)
        wire.close()
    finally:
        host.stop()
    host = Host(binary, root, env=env).ready()
    try:
        wire = host.wire()
        replay = wire.result('store.effect', {'key': 'replay'})
        runs = host.sql('SELECT runs FROM effects WHERE key=?', ('replay',))
        check(replay == first and runs == [(1,)],
              'durable-idempotency: repeat after restart returns stored outcome and never dispatches',
              {'replay': replay, 'runs': runs})
        wire.close()
    finally:
        host.stop()
    print('PASS durable-idempotency', flush=True)


def read_effect(binary, root):
    """A graph read that wrote the managed store and then failed may have had
    an effect: it answers unknown, and a repeat of its key never runs."""
    host = Host(binary, root).ready()
    try:
        wire = host.wire()
        fence = wire.result('graph.query', {'graph': 'gate'})['fence']
        read = lambda key, **args: wire.call('store.read_effect', {'target': {'fence': fence}, 'key': key, **args})
        for how in ('fail', 'panic'):
            failed, again = read(how, **{how: True}), read(how, **{how: True})
            runs = host.sql('SELECT runs FROM effects WHERE key=?', (how,))
            check(failed['error']['details'].get('effect') == 'unknown' and runs == [(1,)]
                  and again['error']['code'] == 'idempotency_uncertain',
                  f'read-effect: a read that wrote the store and then failed ({how}) answers effect unknown and runs once',
                  {'failed': failed, 'again': again, 'runs': runs})
        clean = read('clean', before=True)
        check(clean['error']['details'].get('effect') == 'none', 'a read that failed before writing answers effect none', clean)
        repeat = read('clean')
        check(repeat.get('result') == {'runs': 1}, 'and its key can be used again', repeat)
        wire.close()
    finally:
        host.stop()
    print('PASS read-effect', flush=True)


LEDGER = '''from cardo import operation
@operation("pruned.append", graph=None)
def append(ctx, text: str) -> dict:
    """Append a row.

    :param text: The row's text.
    """
    return ctx.ledger("pruned.rows").append({"text": text})
@operation("pruned.read", graph=None, effect="read")
def read(ctx, after: dict | None = None) -> dict:
    """Read the ledger.

    :param after: The cursor to read after.
    """
    return ctx.ledger("pruned.rows").read(after=after)
'''


def pruned_ledger(binary, root):
    """Reading a pruned module ledger with no cursor starts at its oldest row,
    which is what the lag refusal tells a reader with an old cursor to do."""
    module = Path(root)/'pruned'
    for name, text in (('app.json', '{"name":"pruned"}'), ('operations/rows.py', LEDGER),
                       ('ledgers/rows.json', json.dumps({'name': 'pruned.rows', 'row': {
                           'kind': 'object', 'fields': {'text': {'kind': 'string', 'description': 'the row text'}}, 'required': ['text']}}))):
        (module/name).parent.mkdir(parents=True, exist_ok=True)
        (module/name).write_text(text)
    host = Host(binary, root).ready()
    try:
        wire = host.wire()
        wire.result('kernel.load', {'path': str(module)})
        cursors = [wire.result('pruned.append', {'text': text}) for text in ('one', 'two', 'three')]
        pruned = wire.result('store.prune', {'key': 'pruned.rows', 'through': cursors[1]['seq']})
        check(pruned == {'deleted': 2}, 'the owner prunes two rows', pruned)
        lagged = wire.call('pruned.read', {'after': cursors[0]})
        check(lagged.get('error', {}).get('code') == 'lag', 'a cursor below the floor refuses lag', lagged)
        fresh = wire.call('pruned.read')
        check(fresh.get('ok') and [row['row']['text'] for row in fresh['result']['rows']] == ['three'],
              'pruned-ledger: a read with no cursor, the fix lag names, starts at the oldest row', fresh)
        wire.result('store.prune', {'key': 'pruned.rows', 'through': cursors[2]['seq']})
        empty = wire.call('pruned.read')
        check(empty.get('ok') and empty['result']['rows'] == [], 'a ledger pruned empty reads as empty', empty)
        wire.result('pruned.append', {'text': 'four'})
        resumed = wire.call('pruned.read', {'after': empty['result']['cursor']})
        check(resumed.get('ok') and [row['row']['text'] for row in resumed['result']['rows']] == ['four'],
              'pruned-ledger: the cursor of an empty read resumes', resumed)
        wire.close()
    finally:
        host.stop()
    print('PASS pruned-ledger', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--red-binary')
    parser.add_argument('--workdir', required=True)
    parser.add_argument('--log-dir', required=True)
    args = parser.parse_args()
    Path(args.workdir).mkdir(parents=True, exist_ok=True)
    durable_idempotency(Path(args.binary).resolve(), Path(args.workdir)/'green')
    read_effect(Path(args.binary).resolve(), Path(args.workdir)/'read')
    pruned_ledger(Path(args.binary).resolve(), Path(args.workdir)/'pruned')
    if args.red_binary:
        env = {**os.environ, 'CARDO_STORE_BREAK': 'forget_call_rows'}
        Path(args.log_dir).mkdir(parents=True, exist_ok=True)
        try:
            durable_idempotency(Path(args.red_binary).resolve(), Path(args.workdir)/'red', env)
        except Red as error:
            check('durable-idempotency: repeat after restart' in str(error), 'break hits the replay assertion', str(error))
            (Path(args.log_dir)/'durable-idempotency.red.log').write_text(str(error)+'\n')
            print('PASS durable-idempotency break runs the handler again after restart', flush=True)
        else:
            raise Red('forget_call_rows did not break durable idempotency')


if __name__ == '__main__':
    main()
