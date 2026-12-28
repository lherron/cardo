from pathlib import Path
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time

from harness import listening
from program_sources import CALL_PROGRAM, WIRE_PROGRAM, WORKER_PROGRAM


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
    except ProcessLookupError:
        return False
    # On Linux without an init reaper (e.g. a bare container), an exited
    # process remains a zombie and still answers kill(pid, 0) with 0.
    try:
        with open(f'/proc/{pid}/status') as status:
            for line in status:
                if line.startswith('State:'):
                    return line.split()[1] not in ('Z', 'X')
    except OSError:
        pass
    return True


def kill_if_running(pid):
    # Cleanup must not raise when the process exits first: that would hide the
    # failed assertion and skip the cleanup after it.
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def install_executable(path, source):
    # Another process writes the file. The gates are threads of this one, and a
    # process that another gate starts would briefly inherit our open write
    # handle; until it lets go, Linux refuses to run the file (ETXTBSY).
    subprocess.run(['install', '-m', '755', str(source), str(path)], check=True)


def install_script(path, text):
    source = path.with_name(path.name + '.source')
    source.write_text(text)
    install_executable(path, source)


def appended(path):
    # The records a running program has finished appending. It may be halfway
    # through the last line, so a line counts only once it has its newline.
    return [json.loads(line) for line in path.read_text().split('\n')[:-1]]


class Host:
    # A program says it is alive at most once a second, so a 2.5 s deadline
    # leaves a loaded machine 1.5 s.
    def __init__(self, suite, mode, deadline=2500, raw=False, binary=None, env=None, blocked_stderr=False,
                 program='probe_program', setup=None, ledger=None, wait_operations=False):
        self.dir = Path(tempfile.mkdtemp(prefix='run-', dir=suite.work))
        self.socket = self.dir / 'host.sock'
        config = {'mode': mode, 'record': str(self.dir / 'config.json')}
        # setup(host) runs before the host starts and answers config to add.
        config.update(setup(self) if setup else {})
        self.log = open(self.dir / 'stderr.log', 'w+')
        args = [str(binary or suite.binary), 'serve', '--socket', str(self.socket),
                '--program', program, '--program-config', json.dumps(config),
                '--program-path', str(suite.work), '--alive-ms', str(deadline), '--grace-ms', '250']
        if ledger is not None:
            args += ['--ledger', str(ledger)]
        if wait_operations:
            args += ['--wait-operations']
        self.config_path = self.dir / 'next.json'
        self.config_path.write_text(json.dumps(config))
        args += ['--program-config-file', str(self.config_path)]
        child_env = dict(env or suite.env)
        if raw:
            wrapper = self.dir / 'raw-interpreter'
            install_script(wrapper, '#!/bin/sh\nexec "' + sys.executable + '" -m probe_program\n')
            child_env['CARDO_PROOF_PYTHON'] = str(wrapper)
        self.child = subprocess.Popen(args, env=child_env, stdout=self.log, stderr=subprocess.PIPE if blocked_stderr else self.log)
        assert eventually(lambda: self.listening() or self.child.poll() is not None), 'host setup timeout'
        assert self.child.poll() is None, self.dir.joinpath('stderr.log').read_text()

    def listening(self):
        return listening(self.socket)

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
        # The programs every gate's hosts import, written once: gates run at
        # once, and a rewrite would truncate a file another gate's child is
        # importing.
        (self.work / 'wire_program.py').write_text(WIRE_PROGRAM)
        (self.work / 'call_program.py').write_text(CALL_PROGRAM)
        (self.work / 'probe_program.py').write_text('''import json, os, subprocess, sys, time

def publish(path, value):
    # Whole or not at all: the suite waits for the file to exist, then reads it.
    with open(path + '.tmp', 'w') as f: json.dump(value, f)
    os.replace(path + '.tmp', path)

def hold_child(config):
    child = subprocess.Popen(['/bin/sleep', '300'])
    publish(config['record'] + '.child', child.pid)
    child.wait()

def main(p):
    publish(p.config['record'], p.config)
    with open(p.config['record'] + '.runs', 'a') as f: f.write(json.dumps({'pid': os.getpid(), 'config': p.config}) + '\\n')
    import cardo
    publish(p.config['record'] + '.runtime', {'package': cardo.__file__, 'path': sys.path})
    mode = p.config['mode']
    if mode in ('child', 'child-pid-only'):
        if mode == 'child-pid-only':
            # Break the shell's EOF cleanup by signaling only the program pid.
            os.killpg = os.kill
        hold_child(p.config)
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
    if config['mode'] == 'child': hold_child(config)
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
                if pid: kill_if_running(pid)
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
                    kill_if_running(pid)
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
            runs = appended(h.dir / 'config.json.runs')
            assert runs[-1]['pid'] != runs[0]['pid'], 'G1 restart replaces pid'
            assert runs[-1]['config']['incarnation'] == 'fresh', 'G1 config factory refreshes each spawn'
        finally: h.close()

    def g1_child(self, broken):
        for host_death in ([True] if broken else [False, True]):
            h = Host(self, 'child-pid-only' if broken else 'child', deadline=0, raw=not host_death)
            child_file = h.dir / 'config.json.child'
            try:
                program = h.running()['pid']
                assert eventually(child_file.exists), 'program fixture child writes its pid'
                pid = json.loads(child_file.read_text())
                assert alive(pid), 'program fixture child is running'
                if host_death:
                    h.child.kill()
                    h.child.wait()
                else:
                    h.close()
                assert eventually(lambda: not alive(program), 2), 'program shell exited'
                action = 'host SIGKILL' if host_death else 'stop'
                assert eventually(lambda: not alive(pid), 2), f'G1 child {action}: child is gone'
            finally:
                if child_file.exists():
                    kill_if_running(json.loads(child_file.read_text()))
                h.close()

    def g2(self, broken):
        if not broken:
            h = Host(self, 'wait')
            try:
                assert h.running(), 'G2 waiting program starts'
                time.sleep(5.5)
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
            if not broken:
                assert eventually(lambda: all(m in (h.dir / 'stderr.log').read_text()
                                              for m in ('print-marker', 'raw-marker')), 6), 'G3 stdout reaches stderr'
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
        install_executable(binary, self.binary)
        marker = prefix / 'marker'
        wrapper = prefix / 'interpreter'
        install_script(wrapper, '#!/bin/sh\necho ran >> "' + str(marker) + '"\nexec "' + sys.executable + '" "$@"\n')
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
            assert eventually(marker.exists), 'G5 recorded interpreter marker'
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


def worker_loop(suite):
    """The request and response loop of contract 4.3, driven as WorkerRuntime
    drives it. The error object carries what cardo-execution's
    map_backend_error reads: code, message, details, python_type, traceback."""
    work = Path(tempfile.mkdtemp(prefix='worker-', dir=suite.work))
    (work / 'probe_worker.py').write_text(WORKER_PROGRAM)
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([suite.env['CARDO_PROOF_PACKAGE_DIR'], str(work)]))

    def drive(*flags):
        child = subprocess.Popen([sys.executable, '-m', 'probe_worker', *flags], env=env, text=True,
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        lines = ['not json', json.dumps({'id': 1, 'op': 'nope'}), json.dumps({'id': 2, 'op': 'loud'}),
                 json.dumps({'id': 3, 'op': 'boom'}), json.dumps({'id': 4, 'op': 'refuse'}),
                 json.dumps({'id': 5, 'op': 'nan'}), json.dumps({'id': 6, 'op': 'loud'})]
        out, err = child.communicate('\n'.join(lines) + '\n', timeout=20)
        assert child.returncode == 0, f'worker setup: the loop ends cleanly at stdin EOF: {child.returncode} {err[-300:]}'
        return [json.loads(line) for line in out.splitlines()], err

    replies, err = drive()
    assert [r['id'] for r in replies] == [None, 1, 2, 3, 4, 5, 6], f'worker one reply per line, in order: {replies}'
    assert replies[0]['error']['code'] == 'malformed_request' and replies[1]['error']['code'] == 'unknown_operation', \
        f'worker a malformed line and an unknown operation are answered and the loop goes on: {replies[:2]}'
    assert replies[2] == {'id': 2, 'ok': True, 'result': {'ok': True}} and replies[6]['ok'] and 'stray print' in err, \
        f'worker a print() lands in the log and shifts no reply: {replies[2]}'
    boom = replies[3]['error']
    assert boom['code'] == 'worker_failed' and boom['python_type'] == 'ValueError' \
        and 'ValueError: x' in (boom.get('traceback') or '') and 'in boom' in boom['traceback'], \
        f'worker a handler exception answers its python_type and traceback: {boom}'
    refused = replies[4]['error']
    assert refused['code'] == 'demo_refused' and refused['details'] == {'why': 1} and refused['python_type'] == 'Refused', \
        f'worker a Refused keeps its code and details: {refused}'
    assert replies[5]['error']['code'] == 'extension_contract_violation', \
        f'worker a result that is not strict JSON is a contract violation: {replies[5]}'
    replies, _ = drive('--custom')
    assert replies[3]['error'] == {'code': 'product_failed', 'message': 'x', 'details': {}, 'python_type': 'Custom'} \
        and replies[5]['error']['code'] == 'product_contract', \
        f'worker a product to_error builds the whole error object: {replies[3]} {replies[5]}'


def handler_process(suite):
    """A module's handler process answers what contract 4.3's loop answers for a
    malformed line, and refuses a short handler that calls its own kernel with
    a fix its author can act on."""
    work = Path(tempfile.mkdtemp(prefix='handlers-', dir=suite.work))
    (work / 'operations').mkdir()
    (work / 'operations' / 'probe.py').write_text(
        'from cardo import local, operation\n\n'
        '@operation("probe.reenter", graph=None, effect="read")\n'
        'def reenter() -> dict:\n    """Connect to the kernel that called."""\n'
        f'    local.connect({str(work / "kernel.sock")!r})\n    return {{}}\n')
    env = dict(os.environ, PYTHONPATH=suite.env['CARDO_PROOF_PACKAGE_DIR'])
    lines = ['not json', '[]', '7', json.dumps({'id': 1, 'op': 'worker.runtime_info'}),
             json.dumps({'id': 2, 'op': 'handlers.load', 'args': {
                 'name': 'probe', 'dir': str(work), 'socket': str(work / 'kernel.sock')}}),
             json.dumps({'id': 3, 'op': 'probe.reenter', 'args': {'arguments': {}}})]
    done = subprocess.run([sys.executable, '-m', 'cardo.handlers'], input='\n'.join(lines) + '\n',
                          env=env, text=True, capture_output=True, timeout=20)
    replies = [json.loads(line) for line in done.stdout.splitlines()]
    assert [r['id'] for r in replies] == [None, None, None, 1, 2, 3], \
        f'handlers one reply per line, malformed ones included: {replies} {done.stderr[-300:]}'
    assert all(r['error']['code'] == 'malformed_request' for r in replies[:3]) and replies[3]['ok'], \
        f'handlers a malformed line is answered and the loop goes on: {replies[:4]}'
    assert replies[4]['ok'] and not replies[4]['result']['violations'], f'handlers setup: the probe loads: {replies[4]}'
    refused = replies[5]['error']
    fix = refused['details']['violations'][0]['fix']
    assert refused['code'] == 'reentrant_call' and 'long=True' in fix and 'timeout=' in fix \
        and 'ctx.app' in fix and not re.search(r'\bT-\d', fix), \
        f'handlers the reentrant_call fix says what to do now and names no task: {refused}'


def wait_nothing(suite):
    """A wait that can never return is a programming error, and it would
    tick alive for ever, so the host would never restart the program. It
    raises instead. With a timeout it is the loop's sleep and answers None."""
    code = (
        "import os, sys\n"
        "from cardo import wire\n"
        "r, w = os.pipe()\n"
        "client = wire.connect(sys.argv[1]) if len(sys.argv) > 1 else wire.over(r, w)\n"
        "print(client.wait([], timeout=0.05))\n"
        "try:\n"
        "    client.wait([])\n"
        "    print('returned')\n"
        "except ValueError as error:\n"
        "    print('ValueError')\n"
    )
    env = dict(os.environ, PYTHONPATH=suite.env['CARDO_PROOF_PACKAGE_DIR'])
    try:
        out = subprocess.run([sys.executable, '-c', code], env=env, capture_output=True, text=True, timeout=5).stdout
    except subprocess.TimeoutExpired:
        out = 'hung'
    assert out.split() == ['None', 'ValueError'], \
        f'wait with a timeout and no watch answers None; with neither it raises ValueError: {out!r}'
