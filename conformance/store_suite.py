#!/usr/bin/env python3
"""Durable-idempotency conformance: replay after a process restart never dispatches.
The red build's forget_call_rows break drops wire-call rows at open; this must
fail the same replay assertion, rather than startup or protocol setup.
"""
import argparse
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--red-binary')
    parser.add_argument('--workdir', required=True)
    parser.add_argument('--log-dir', required=True)
    args = parser.parse_args()
    Path(args.workdir).mkdir(parents=True, exist_ok=True)
    durable_idempotency(Path(args.binary).resolve(), Path(args.workdir)/'green')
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
