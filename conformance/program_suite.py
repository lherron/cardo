#!/usr/bin/env python3
"""Black-box process gates. --prove-red requires each break to hit its gate assertion."""
import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time


def eventually(check, seconds=6):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(.03)
    return None


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


class Host:
    def __init__(self, suite, mode, deadline=1500, raw=False, binary=None, env=None, blocked_stderr=False):
        self.dir = Path(tempfile.mkdtemp(prefix='run-', dir=suite.work))
        self.socket = self.dir / 'host.sock'
        config = {'mode': mode, 'record': str(self.dir / 'config.json')}
        self.log = open(self.dir / 'stderr.log', 'w+')
        args = [str(binary or suite.binary), 'serve', '--socket', str(self.socket),
                '--program', 'probe_program', '--program-config', json.dumps(config),
                '--program-path', str(suite.work), '--alive-ms', str(deadline), '--grace-ms', '250']
        self.config_path = self.dir / 'next.json'
        self.config_path.write_text(json.dumps(config))
        args += ['--program-config-file', str(self.config_path)]
        child_env = dict(env or suite.env)
        if raw:
            wrapper = self.dir / 'raw-interpreter'
            wrapper.write_text('#!/bin/sh\nexec \"' + sys.executable + '\" -m probe_program\n')
            wrapper.chmod(0o755)
            child_env['CARDO_PROOF_PYTHON'] = str(wrapper)
        self.child = subprocess.Popen(args, env=child_env, stdout=self.log, stderr=subprocess.PIPE if blocked_stderr else self.log)
        assert eventually(lambda: self.socket.exists() or self.child.poll() is not None), 'host setup timeout'
        assert self.child.poll() is None, self.dir.joinpath('stderr.log').read_text()

    def status(self):
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(3)
            sock.connect(str(self.socket))
            sock.sendall(b'{"id":"p","op":"proof.programs","args":{}}\n')
            response = json.loads(sock.makefile('rb').readline())
            assert response['ok'], response
            return response['result']['programs'][0]

    def running(self):
        return eventually(lambda: s if (s := self.status())['state'] == 'running' else None)

    def close(self):
        if self.child.poll() is None:
            self.child.terminate()
        self.child.wait(timeout=12)
        self.log.close()


class Suite:
    def __init__(self, binary, work):
        self.binary = Path(binary).resolve()
        self.work = Path(work).resolve()
        self.work.mkdir(parents=True, exist_ok=True)
        self.env = dict(os.environ, CARDO_PROOF_PYTHON=sys.executable,
                        CARDO_PROOF_PACKAGE_DIR=str(Path(__file__).resolve().parent.parent / 'crates/cardo-execution/python'))
        (self.work / 'probe_program.py').write_text('''import json, os, sys, time

def main(p):
    with open(p.config['record'], 'w') as f: json.dump(p.config, f)
    with open(p.config['record'] + '.runs', 'a') as f: f.write(json.dumps({'pid': os.getpid(), 'config': p.config}) + '\\n')
    import cardo
    with open(p.config['record'] + '.runtime', 'w') as f:
        json.dump({'package': cardo.__file__, 'path': sys.path}, f)
    mode = p.config['mode']
    if mode == 'exit': return
    if mode == 'noise':
        print('print-marker', flush=True)
        os.write(1, b'raw-marker\\n')
    if mode == 'stderr': os.write(2, b'x' * 1048576)
    if mode == 'exception': raise ValueError('x' * 1048576)
    if mode == 'atexit':
        import atexit
        atexit.register(lambda: time.sleep(60))
        return
    if mode == 'hang':
        while True: pass
    while True: p.wait(.1)

if __name__ == '__main__':
    config = json.loads(sys.stdin.readline())
    if config['mode'] == 'noise': os.write(1, b'print-marker\\nraw-marker\\n')
    while True: time.sleep(.1)
''')

    def g1(self, broken):
        for mode in ['wait', 'hang']:
            h = Host(self, mode, deadline=0, raw=broken and mode == 'hang')
            pid = None
            try:
                pid = h.running()['pid']
                if not broken or mode != 'hang':
                    assert eventually(lambda: (h.dir / 'config.json').exists()), 'G1 config delivered'
                    assert json.loads((h.dir / 'config.json').read_text())['mode'] == mode, 'G1 config unchanged'
                h.child.kill()
                h.child.wait()
                assert eventually(lambda: not alive(pid), 2), 'G1 no program process after host death'
            finally:
                if pid and alive(pid): os.kill(pid, signal.SIGKILL)
                h.close()
        if not broken:
            for mode in ['stderr', 'exception']:
                h = Host(self, mode, deadline=0, blocked_stderr=True)
                pid = h.running()['pid']
                assert eventually(lambda: (h.dir / 'config.json').exists()), 'G1 blocked-output program started'
                h.child.kill()
                h.child.wait()
                try:
                    assert eventually(lambda: not alive(pid), 2), 'G1 EOF exit survives undrained stderr and traceback'
                finally:
                    if alive(pid): os.kill(pid, signal.SIGKILL)
                    h.close()
        for raw in [False, True]:
            h = Host(self, 'wait', deadline=0, raw=raw)
            pid = h.running()['pid']
            started = time.monotonic()
            h.close()
            if raw: assert time.monotonic() - started >= .20, 'G1 host waits grace before killing raw child'
            assert not alive(pid), 'G1 stop reaps child, including EOF-ignoring raw child'
        h = Host(self, 'atexit')
        try:
            assert eventually(lambda: h.status()['reason'] == 'exited', 2), 'G1 shell bypasses interpreter exit handlers'
        finally: h.close()
        h = Host(self, 'exit')
        try:
            first = eventually(lambda: s if (s := h.status())['reason'] == 'exited' else None)
            replacement = json.loads(h.config_path.read_text())
            replacement['incarnation'] = 'fresh'
            h.config_path.write_text(json.dumps(replacement))
            assert first and first['backoff_ms'] == 1000, 'G1 exit backoff starts at one second'
            second = eventually(lambda: s if (s := h.status())['restarts'] >= 1 and s['reason'] == 'exited' else None)
            assert second and second['backoff_ms'] >= 2000, 'G1 restart grows backoff'
            runs = [json.loads(line) for line in (h.dir / 'config.json.runs').read_text().splitlines()]
            assert runs[-1]['pid'] != runs[0]['pid'], 'G1 restart replaces pid'
            assert runs[-1]['config']['incarnation'] == 'fresh', 'G1 config factory refreshes each spawn'
        finally: h.close()

    def g2(self, broken):
        if not broken:
            h = Host(self, 'wait')
            try:
                assert h.running(), 'G2 waiting program starts'
                time.sleep(3.2)
                status = h.status()
                assert status['state'] == 'running' and status['restarts'] == 0, 'G2 waiting program outlives the deadline'
            finally: h.close()
        h = Host(self, 'hang', deadline=0 if broken else 1500)
        try:
            assert eventually(lambda: h.status()['reason'] == 'silent', 4), 'G2 hung loop restarts for silence'
        finally: h.close()

    def g3(self, broken):
        h = Host(self, 'noise', deadline=0, raw=broken)
        try:
            first = h.status()
            time.sleep(.4)
            current = h.status()
            assert current['state'] == 'running' and (first.get('pid') is None or current['pid'] == first['pid']), 'G3 stray stdout preserves program'
            log = (h.dir / 'stderr.log').read_text()
            assert 'print-marker' in log and 'raw-marker' in log, 'G3 stdout reaches stderr'
        finally: h.close()
        h = Host(self, 'noise', deadline=0, raw=True)
        try:
            assert eventually(lambda: h.status()['reason'] == 'violation'), 'G3 raw protocol violation restarts'
        finally: h.close()

    def g5(self, broken):
        prefix = self.work / ('prefix-red' if broken else 'prefix')
        lib = prefix / 'lib/cardo-proof'
        (prefix / 'bin').mkdir(parents=True, exist_ok=True)
        binary = prefix / 'bin/cardo-proof'
        shutil.copy2(self.binary, binary)
        marker = prefix / 'marker'
        wrapper = prefix / 'interpreter'
        wrapper.write_text('#!/bin/sh\necho ran >> "' + str(marker) + '"\nexec "' + sys.executable + '" "$@"\n')
        wrapper.chmod(0o755)
        # Installed through a symlink, as a package manager's stable path is.
        link = prefix / 'interpreter-link'
        link.unlink(missing_ok=True)
        link.symlink_to(wrapper)
        subprocess.run([str(binary), 'install-python', str(lib), str(link)], check=True)
        assert json.loads((lib / 'runtime.json').read_text())['python_executable'] == str(link), 'G5 pin records the interpreter path as named'
        marker.unlink(missing_ok=True)
        if broken:
            pin = json.loads((lib / 'runtime.json').read_text())
            pin['python_executable'] = sys.executable
            (lib / 'runtime.json').write_text(json.dumps(pin))
        env = dict(os.environ)
        env.pop('CARDO_PROOF_PYTHON', None)
        env.pop('CARDO_PROOF_PACKAGE_DIR', None)
        h = Host(self, 'wait', binary=binary, env=env)
        try:
            assert h.running(), 'G5 installed package starts'
            assert marker.exists(), 'G5 recorded interpreter marker'
            assert eventually(lambda: (h.dir / 'config.json.runtime').exists()), 'G5 program reports package path'
            runtime = json.loads((h.dir / 'config.json.runtime').read_text())
            assert Path(runtime['package']).is_relative_to(lib / 'python/cardo'), 'G5 package comes from installed prefix'
            assert self.env['CARDO_PROOF_PACKAGE_DIR'] not in runtime['path'], 'G5 no source package directory on path'
        finally: h.close()
        pin_path = lib / 'runtime.json'
        record = json.loads(pin_path.read_text())
        record['python_executable'] = '/nonexistent/interpreter'
        pin_path.write_text(json.dumps(record))
        env['CARDO_PROOF_PYTHON'] = str(wrapper)
        h = Host(self, 'wait', binary=binary, env=env)
        try: assert h.running(), 'G5 override wins over recorded executable'
        finally: h.close()
        env.pop('CARDO_PROOF_PYTHON')
        pin_path.unlink()
        result = subprocess.run([str(binary), 'serve', '--socket', str(prefix / 'missing.sock'), '--program', 'probe_program'], env=env, capture_output=True, text=True)
        assert result.returncode and 'runtime.json' in result.stderr, 'G5 missing pin refused with path'
        env['CARDO_PROOF_PYTHON'] = str(wrapper)
        h = Host(self, 'wait', binary=binary, env=env)
        try: assert h.running(), 'G5 override wins without runtime file'
        finally: h.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    parser.add_argument('--workdir', required=True)
    parser.add_argument('--prove-red', action='store_true')
    parser.add_argument('--log-dir')
    args = parser.parse_args()
    suite = Suite(args.binary, args.workdir)
    results = {}
    for gate in ['G1', 'G2', 'G3', 'G5']:
        run = getattr(suite, gate.lower())
        run(False)
        print(gate, 'PASS', flush=True)
        results[gate] = {'green': 'PASS'}
        if args.prove_red:
            try: run(True)
            except AssertionError as error:
                assert str(error).startswith(gate), f'{gate} failed during setup: {error}'
                log = Path(args.log_dir or args.workdir)
                log.mkdir(parents=True, exist_ok=True)
                (log / (gate + '.red.log')).write_text(str(error) + '\n')
                results[gate]['red'] = str(error)
                print(gate, 'RED:', error, flush=True)
            else: raise AssertionError(gate + ' break did not fail')
    (suite.work / 'result.json').write_text(json.dumps(results, indent=2) + '\n')

if __name__ == '__main__': main()
