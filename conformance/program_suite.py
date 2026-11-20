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
import threading
import time

import harness
import long_suite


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
    def __init__(self, suite, mode, deadline=1500, raw=False, binary=None, env=None, blocked_stderr=False,
                 program='probe_program', setup=None, ledger=None):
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
        assert eventually(lambda: self.listening() or self.child.poll() is not None), 'host setup timeout'
        assert self.child.poll() is None, self.dir.joinpath('stderr.log').read_text()

    def listening(self):
        """The host accepts connections. Its socket file exists from bind,
        before listen, and a connect in between is refused."""
        if not self.socket.exists():
            return False
        try:
            with socket.socket(socket.AF_UNIX) as sock:
                sock.connect(str(self.socket))
            return True
        except OSError:
            return False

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
                    pid = json.loads(child_file.read_text())
                    if alive(pid):
                        os.kill(pid, signal.SIGKILL)
                h.close()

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



WIRE_PROGRAM = r'''import json, os
from cardo import operations, wire


def stalls_after(path, change):
    try:
        with open(path) as f: node = f.read().strip()
    except FileNotFoundError:
        return False
    return not node or node in [row['id'] for row in change.upsert or []]


def record(p, **entry):
    entry['pid'] = os.getpid()
    with open(p.config['record'] + '.ndjson', 'a') as f:
        f.write(json.dumps(entry) + '\n')


class Missing(wire.Refused):
    """the hand-written table's class for graph_unknown"""
    code = 'graph_unknown'


class Table:
    ERRORS = {'graph_unknown': Missing}


class Listed:
    OPERATIONS = ('nonvisual.inspect',)


def over_leg(p, cfg):
    read_fd = os.open(cfg['to_program'], os.O_RDONLY | os.O_NONBLOCK)
    write_fd = os.open(cfg['from_program'], os.O_WRONLY)
    client = wire.over(read_fd, write_fd, program=p, table=Table)
    session = client.call('graph.inspect', {'graph': cfg['document']})['session']
    try:
        client.call('graph.inspect', {'graph': cfg['document'] + '-missing'})
        refused = None
    except wire.Refused as e:
        refused = type(e).__name__
    # Table has no OPERATIONS, so a product operation goes to the kernel,
    # which answers it (here a refusal for its missing target).
    try:
        client.call('nonvisual.inspect', {'graph': cfg['document']})
        product = {'answered': True}
    except wire.Refused as e:
        product = {'code': e.code, 'request_id': e.request_id}
    record(p, over={'session': session, 'refused': refused, 'product': product})
    while not os.path.exists(cfg['to_program'] + '.closed'):
        p.wait(.05)
    errors = []
    for _ in range(2):
        try:
            client.call('graph.inspect', {'graph': cfg['document']})
            errors.append(None)
        except Exception as e:
            errors.append(type(e).__name__)
    record(p, over_closed=errors)


def connect(p, cfg):
    # The host spawns its program before it binds its socket.
    while True:
        try:
            return wire.connect(cfg['socket'], program=None if cfg.get('untick') else p,
                                timeout=cfg.get('timeout', 30),
                                client='program-suite/1', caller='program:wire-probe')
        except wire.Disconnected:
            p.wait(.05)


def main(p):
    cfg = p.config
    client = connect(p, cfg)
    if cfg['mode'] == 'held':
        record(p, calling=True)
        try:
            client.call('graph.inspect', {'graph': 'held'})
            record(p, held='answered')
        except wire.CallTimeout:
            record(p, held='CallTimeout')
        while True:
            p.wait(1)
    try:
        client.call('graph.open', {'graph': cfg['document'],
                                      'durability': {'mode': 'explicit_save', 'path': cfg['path']}})
    except operations.GraphOpen:
        pass
    if cfg['mode'] == 'watch':
        try:
            client.call('graph.inspect', {'graph': cfg['document'] + '-missing'})
        except wire.Refused as e:
            record(p, refused=type(e).__name__, code=e.code, named=type(e) is operations.ERRORS.get(e.code))
        listed = wire.connect(cfg['socket'], table=Listed, client='program-suite/1', caller='program:wire-probe')
        try:
            listed.call('nonvisual.unlisted', {'graph': cfg['document']})
            record(p, unlisted='sent')
        except wire.Refused as e:
            record(p, unlisted={'code': e.code, 'request_id': e.request_id})
        listed.close()
        over_leg(p, cfg)
    if cfg['mode'] == 'follow':
        follow = client.open_follow('proof', filter=cfg.get('filter'), after=cfg.get('after'))
        watch = client.open_watch(cfg['document'], type='metric')
        missing = client.open_follow('nope')
        try:
            client.wait([missing])
        except wire.Refused as error:
            record(p, source_unknown={'code': error.code, 'named': type(error) is operations.ERRORS.get(error.code)})
        finally:
            missing.close()
        while True:
            while os.path.exists(cfg['stall']):
                record(p, stalled=True)
                while os.path.exists(cfg['stall']): p.wait(.05)
            stream, value = client.wait([follow, watch])
            record(p, stream='follow' if stream is follow else 'watch', value=value._asdict(),
                   cursor=follow.cursor)
    if cfg['mode'] == 'multi':
        watches = {name: client.open_watch(cfg['document'], type=name) for name in ('metric', 'ledger')}
        names = {id(w): name for name, w in watches.items()}
        while True:
            got = client.wait(list(watches.values()), timeout=cfg['wait_timeout'])
            if got is None:
                record(p, timed_out=True)
                continue
            watch, change = got
            record(p, watch=names[id(watch)], change=change._asdict())
    for change in client.watch(cfg['document'], type='metric'):
        record(p, change=change._asdict())
        # The stall file names the node whose diff the program takes before
        # stalling, so a stall set just after one diff cannot stop the next.
        if stalls_after(cfg['stall'], change):
            while os.path.exists(cfg['stall']):
                p.wait(.05)
'''


class Proxy:
    """The suite's proxy between a program and its host. cut() drops every
    connection; `hold` stops forwarding replies; `swallow_lag` (G4's break)
    eats each lag event and keeps the program's side of the connection open."""

    def __init__(self, upstream, listen):
        self.upstream, self.listen = str(upstream), str(listen)
        self.hold = self.swallow_lag = self.lag_resume = False
        self.pairs = []
        self.server = socket.socket(socket.AF_UNIX)
        self.server.bind(self.listen)
        self.server.listen()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            up = socket.socket(socket.AF_UNIX)
            # The host binds after it spawns its program; wait for it.
            if not eventually(lambda: up.connect_ex(self.upstream) == 0, 10):
                client.close()
                continue
            self.pairs.append((client, up))
            threading.Thread(target=self._pump, args=(client, up, False), daemon=True).start()
            threading.Thread(target=self._pump, args=(up, client, True), daemon=True).start()

    def _pump(self, src, dst, downstream):
        buf = b''
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                buf += data
                while b'\n' in buf:
                    line, buf = buf.split(b'\n', 1)
                    if downstream and self.hold:
                        continue
                    if downstream and self.swallow_lag and b'"event"' in line and b'"lag"' in line:
                        continue
                    if not downstream and self.lag_resume:
                        request = json.loads(line)
                        args = request.get('args') or {}
                        if request.get('op') == 'events.subscribe' and 'after' in args:
                            # The real wire's retention refusal shape. Never forward it.
                            src.sendall((json.dumps({'id': request['id'], 'ok': False, 'error': {
                                'code': 'lag', 'message': 'resume cursor was pruned', 'details': {
                                    'source': args['source'], 'after': args['after'],
                                    'floor': args['after'] + 1}}}) + '\n').encode())
                            continue
                    dst.sendall(line + b'\n')
        except OSError:
            pass
        if downstream and self.swallow_lag:
            return
        self._drop(src, dst)

    def _drop(self, *socks):
        for s in socks:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self):
        pairs, self.pairs = self.pairs, []
        for pair in pairs:
            self._drop(*pair)

    def close(self):
        self.server.close()
        self.cut()


class Raw:
    """The suite's own line client to a host."""

    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(30)
        self.sock.connect(str(path))
        self.file = self.sock.makefile('rw', encoding='utf-8')
        self.n = 0

    def call(self, op, args=None, *, target=None):
        self.n += 1
        request = {'id': self.n, 'op': op, 'args': args or {}}
        if target is not None:
            request['target'] = target
        self.file.write(json.dumps(request) + '\n')
        self.file.flush()
        reply = json.loads(self.file.readline())
        assert reply.get('id') == self.n, reply
        return reply

    def ok(self, op, args=None, *, target=None):
        reply = self.call(op, args, target=target)
        assert reply.get('ok') is True, reply
        return reply

    def fence(self, doc):
        head = self.ok('graph.inspect', {'graph': doc})['result']
        return {'kind': 'whole_graph', 'graph': doc, 'session': head['session'], 'revision': head['revision']}

    def put(self, doc, node_id, value, family='metric'):
        return self.ok('nonvisual.apply_batch', {
            'edits': [{'kind': 'nonvisual.put', 'id': node_id, 'family': family, 'value': value}]},
            target={'fence': self.fence(doc)})

    def flood(self, doc, commits):
        """`commits` pipelined writes, replies read beside them."""
        fence = self.fence(doc)
        writer = Raw(self.sock.getpeername())
        replies = []
        reader = threading.Thread(target=lambda: replies.extend(
            json.loads(writer.file.readline()) for _ in range(commits)))
        reader.start()
        for i in range(commits):
            writer.file.write(json.dumps({'id': i, 'op': 'nonvisual.apply_batch', 'args': {
                'edits': [{'kind': 'nonvisual.put', 'id': 'flood', 'family': 'metric', 'value': i}]},
                'target': {'fence': dict(fence, revision=fence['revision'] + i)}}) + '\n')
        writer.file.flush()
        reader.join()
        writer.sock.close()
        return [r for r in replies if not r.get('ok')]

    def query(self, doc, type='metric'):
        args, rows = {'graph': doc, 'type': type}, []
        while True:
            result = self.ok('graph.query', args)['result']
            rows += result['rows']
            if not result.get('next'):
                return rows, result['fence']
            args = dict(args, after=result['next'])


def records(host):
    path = host.dir / 'config.json.ndjson'
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def wire_host(suite, mode, deadline=0, proxy=None, **config):
    """A host running WIRE_PROGRAM, through a suite proxy when `proxy` is a
    dict of the proxy's flags, set before the program starts."""

    def setup(host):
        host.proxy = Proxy(host.socket, host.dir / 'p.sock') if proxy is not None else None
        for flag, value in (proxy or {}).items():
            setattr(host.proxy, flag, value)
        target = host.proxy.listen if proxy is not None else str(host.socket)
        if mode == 'watch':
            host.bridge = Bridge(host)
            config.update(to_program=str(host.bridge.to_program), from_program=str(host.bridge.from_program))
        return dict(config, socket=target, document=f'{mode}-doc', path=str(host.dir / 'doc.cardo.json'),
                    stall=str(host.dir / 'stall'))
    return Host(suite, mode, deadline=deadline, program='wire_program', setup=setup)


def close_wire_host(host):
    if host.proxy:
        host.proxy.close()
    host.close()


def host_requests(host):
    """The host's rpc.request log lines (it logs to the stderr the suite keeps)."""
    lines = []
    for text in (host.dir / 'stderr.log').read_text().splitlines():
        if '"rpc.request"' in text:
            try:
                lines.append(json.loads(text))
            except ValueError:
                pass
    return lines


def seen(host, key, after=0, pid=None):
    """The program's records carrying `key`, from index `after`."""
    return [r for r in records(host)[after:] if key in r and (pid is None or r['pid'] == pid)]


def same_rows(change, raw, doc, type='metric'):
    rows, fence = raw.query(doc, type)
    key = lambda row: json.dumps(row, sort_keys=True)
    return change['fence'] == fence and sorted(map(key, change['rows'])) == sorted(map(key, rows))


class Bridge:
    """G4's descriptor leg: two FIFOs the program opens, bridged to its own
    host connection. close() ends it as a caller ending its child would."""

    def __init__(self, host):
        self.to_program, self.from_program = host.dir / 'to.fifo', host.dir / 'from.fifo'
        os.mkfifo(self.to_program)
        os.mkfifo(self.from_program)
        self.host, self.after_close = host, []
        self.closed = False
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        out = os.open(self.to_program, os.O_WRONLY)       # waits for the program's reader
        inp = os.open(self.from_program, os.O_RDONLY)     # waits for the program's writer
        assert eventually(lambda: self.host.socket.exists(), 10), 'G4 setup: host socket'
        up = socket.socket(socket.AF_UNIX)
        up.connect(str(self.host.socket))
        self.up, self.out = up, out

        def down():
            while True:
                try:
                    data = up.recv(65536)
                except OSError:
                    data = b''
                if not data:
                    os.close(out)
                    return
                os.write(out, data)
        threading.Thread(target=down, daemon=True).start()
        while True:
            data = os.read(inp, 65536)
            if not data:
                return
            if self.closed:
                self.after_close.append(data)
                continue
            up.sendall(data)

    def close(self):
        self.closed = True
        self.up.shutdown(socket.SHUT_RDWR)


def g4(suite, broken):
    h = wire_host(suite, 'watch', proxy={'swallow_lag': broken})
    raw = None
    try:
        bridge = h.bridge
        refused = eventually(lambda: seen(h, 'refused'), 10)
        assert refused, 'G4 setup: the program made its bad call'
        assert refused[0]['refused'] == 'GraphUnknown' and refused[0]['named'], \
            f'G4 a bad call raises the named Refused subclass: {refused[0]}'
        over = eventually(lambda: seen(h, 'over'), 10)
        assert over and over[0]['over']['session'] and over[0]['over']['refused'] == 'Missing', \
            f'G4 a wire.over client calls and raises the hand table class: {over}'
        product = over[0]['over']['product']
        assert product.get('answered') or product.get('request_id') is not None, \
            f'G4 a table without OPERATIONS gates nothing: a product operation reaches the kernel: {product}'
        unlisted = seen(h, 'unlisted')
        sent = [line['data'] for line in host_requests(h) if line['data'].get('op') == 'nonvisual.unlisted']
        assert unlisted and unlisted[0]['unlisted'] == {'code': 'unknown_operation', 'request_id': None} and not sent, \
            f'G4 a table with OPERATIONS refuses an unlisted operation before sending: {unlisted} sent {sent}'
        bridge.close()
        (h.dir / 'to.fifo.closed').touch()
        closed = eventually(lambda: seen(h, 'over_closed'), 10)
        assert closed and closed[0]['over_closed'] == ['Disconnected', 'Disconnected'], \
            f'G4 after the pipe closes a wire.over client raises Disconnected: {closed}'
        time.sleep(.3)
        assert len(b''.join(bridge.after_close).splitlines()) <= 1, \
            f'G4 a closed wire.over client sends nothing more: {bridge.after_close}'
        first = eventually(lambda: seen(h, 'change'), 10)
        assert first and first[0]['change']['reset'] and first[0]['change']['rows'] == [], \
            f'G4 the watch yields the snapshot first: {first}'
        labelled = [line['data'] for line in host_requests(h)
                    if line['data'].get('client') == 'program-suite/1'
                    and line['data'].get('caller') == 'program:wire-probe']
        assert {'graph.open', 'graph.inspect'} <= {data['op'] for data in labelled}, \
            f"G4 the client's requests carry its client and caller labels: {[d['op'] for d in labelled]}"
        pid, doc = first[0]['pid'], 'watch-doc'
        raw = Raw(h.socket)
        for i in range(3):
            receipt = raw.put(doc, f'm-{i}', {'n': i})['receipt']['receipt_id']
            got = eventually(lambda: [r for r in seen(h, 'change', pid=pid)
                                      if r['change']['receipt_id'] == receipt])
            assert got and [row['id'] for row in got[0]['change']['upsert']] == [f'm-{i}'] \
                and not got[0]['change']['reset'], f'G4 each commit yields its diff: {records(h)[-2:]}'
        (h.dir / 'stall').write_text('trigger')
        mark = len(records(h))
        raw.put(doc, 'trigger', {'n': -1})
        # Setup, not a claim: under a loaded host the program has taken more
        # than the default wait to read this diff (two sightings, T-13549).
        assert eventually(lambda: seen(h, 'change', mark), seconds=30), 'G4 setup: the program took the trigger diff'
        refusals = raw.flood(doc, 3000)
        assert not refusals, f'G4 setup: the flood lands: {refusals[:1]}'
        mark = len(records(h))
        (h.dir / 'stall').unlink()
        relisted = eventually(lambda: [r for r in seen(h, 'change', mark) if r['change']['reset']], 15)
        assert relisted and relisted[0]['pid'] == pid and same_rows(relisted[0]['change'], raw, doc), \
            f'G4 after lag the next reset equals graph.query at its fence: {len(seen(h, "change", mark))} changes ' \
            f'since the flood, resets {[r["change"]["fence"] for r in relisted or []][:1]}'
        mark = len(records(h))
        h.proxy.cut()
        cut = eventually(lambda: seen(h, 'change', mark), 10)
        assert cut and cut[0]['pid'] == pid and cut[0]['change']['reset'] and same_rows(cut[0]['change'], raw, doc), \
            f'G4 after a cut the next change is a reset equal to graph.query: {cut[:1]}'
        status = h.status()
        assert status['restarts'] == 0 and status['pid'] == pid, f'G4 the program ran throughout: {status}'
    finally:
        if raw:
            raw.sock.close()
        close_wire_host(h)
    g4_several(suite)


def g4_several(suite):
    """G4's several-watch leg (amendment A2): one wait over a metric watch
    and a ledger watch. The program does nothing but wait, so three Nones
    in a row (twice the deadline) without a restart mean the wait ticks."""
    h = wire_host(suite, 'multi', deadline=1500, proxy={}, wait_timeout=1.0)
    raw = None
    try:
        def firsts(after=0):
            got = {}
            for r in seen(h, 'watch', after):
                got.setdefault(r['watch'], r)
            return got if len(got) == 2 else None
        first = eventually(firsts, 10)
        assert first and all(r['change']['reset'] and r['change']['rows'] == [] for r in first.values()), \
            f'G4 several: each watch yields its snapshot first from the one wait: {first or records(h)[-3:]}'
        pid, doc = first['metric']['pid'], 'multi-doc'
        raw = Raw(h.socket)
        for i, family in enumerate(['metric', 'ledger', 'ledger', 'metric']):
            receipt = raw.put(doc, f'{family}-{i}', {'n': i}, family)['receipt']['receipt_id']
            got = eventually(lambda: [r for r in seen(h, 'watch', pid=pid) if r['change']['receipt_id'] == receipt])
            assert got and len(got) == 1 and got[0]['watch'] == family and not got[0]['change']['reset'] \
                and [row['id'] for row in got[0]['change']['upsert']] == [f'{family}-{i}'], \
                f'G4 several: a commit to each type yields that watch\'s diff from the one wait: {got or records(h)[-3:]}'
        mark = len(records(h))
        timed = eventually(lambda: len(seen(h, 'timed_out', mark)) >= 3, 8)
        status = h.status()
        assert timed and not seen(h, 'watch', mark) and status['restarts'] == 0 and status['pid'] == pid, \
            f'G4 several: a wait with a short timeout and no commit returns None, not restarted: {status} {records(h)[mark:]}'
        mark = len(records(h))
        h.proxy.cut()
        cut = eventually(lambda: firsts(mark), 10)
        assert cut and all(cut[t]['pid'] == pid and cut[t]['change']['reset'] and same_rows(cut[t]['change'], raw, doc, t)
                           for t in ('metric', 'ledger')), \
            f'G4 several: after a cut each watch yields its own reset equal to graph.query: {cut or records(h)[mark:]}'
        status = h.status()
        assert status['restarts'] == 0 and status['pid'] == pid, f'G4 several: the program ran throughout: {status}'
    finally:
        if raw:
            raw.sock.close()
        close_wire_host(h)


def ledger_command(suite, ledger, verb, count):
    result = subprocess.run([str(suite.binary), 'ledger', '--ledger', str(ledger), verb, str(count)],
                            env=suite.env, capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


def follow_host(suite, ledger, after=None, broken=False):
    def setup(h):
        h.proxy = Proxy(h.socket, h.dir / 'p.sock')
        h.proxy.lag_resume = broken
        return {'socket': h.proxy.listen, 'document': 'follow-doc', 'path': str(h.dir / 'doc.cardo.json'),
                'stall': str(h.dir / 'stall'), 'after': after}
    return Host(suite, 'follow', program='wire_program', setup=setup, ledger=ledger)


def follow_values(h, mark=0):
    return [r['value'] for r in records(h)[mark:] if r.get('stream') == 'follow']


def followed_rows(h, mark=0):
    return [e['cursor']['seq'] for e in follow_values(h, mark) if e['kind'] == 'row']


def caught_up(h, mark=0):
    return any(e['kind'] == 'caught_up' for e in follow_values(h, mark))


def follow_start(suite):
    ledger = Path(tempfile.mkdtemp(prefix='g7-', dir=suite.work)) / 'ledger.sqlite'
    # Boot on an empty source to obtain a real c0, then start the replaying program.
    first = follow_host(suite, ledger)
    try:
        assert eventually(lambda: caught_up(first)), 'G7 setup: empty follow caught up'
        c0 = follow_values(first)[-1]['cursor']
    finally:
        close_wire_host(first)
    seqs = ledger_command(suite, ledger, 'append', 4)['seqs']
    h = follow_host(suite, ledger, c0)
    return h, ledger, seqs


def g7_replay(suite, h, ledger, seqs):
    assert eventually(lambda: caught_up(h)), 'G7 replay: caught up after replay'
    values = follow_values(h)
    assert followed_rows(h) == seqs and [e['kind'] for e in values] == ['row'] * len(seqs) + ['caught_up'], \
        f'G7 replay: N rows once in seq order, then one caught_up: {values}'
    assert all(e['source'] == 'proof' and e['row'] == {
        'kind': 'proof.row', 'identity': {'n': i}, 'payload': {'n': i}}
        for i, e in enumerate(values[:-1])), f'G7 replay: source and complete ledger rows: {values}'
    assert eventually(lambda: any(r.get('stream') == 'watch' for r in records(h))), 'G7 replay: watch snapshot'
    unknown = seen(h, 'source_unknown')
    assert unknown and unknown[0]['source_unknown'] == {'code': 'source_unknown', 'named': True}, \
        f'G7 source_unknown: first wait raises the named subclass: {unknown}'
    seqs += ledger_command(suite, ledger, 'append', 1)['seqs']
    assert eventually(lambda: followed_rows(h) == seqs), 'G7 replay: next row arrives live'
    raw = Raw(h.socket)
    try:
        receipt = raw.put('follow-doc', 'mixed', {'n': 1})['receipt']['receipt_id']
        assert eventually(lambda: any(r.get('stream') == 'watch' and
                          r['value']['receipt_id'] == receipt and not r['value']['reset'] for r in records(h))), \
            'G7 replay: document diff from the same mixed wait'
    finally:
        raw.file.close()
        raw.sock.close()
    print('G7 leg 1 replay and mixed wait PASS', flush=True)


def g7_connection(suite, broken):
    h, ledger, seqs = follow_start(suite)
    try:
        g7_replay(suite, h, ledger, seqs)
        # Stall the loop at an acknowledged boundary; append while disconnected.
        stall = h.dir / 'stall'
        stall.touch()
        ledger_command(suite, ledger, 'append', 1)
        assert eventually(lambda: seen(h, 'stalled')), 'G7 loss setup: loop stalled'
        mark = len(records(h))
        pid = h.status()['pid']
        h.proxy.lag_resume = broken
        h.proxy.cut()
        expected = ledger_command(suite, ledger, 'append', 3)['seqs']
        stall.unlink()
        assert eventually(lambda: caught_up(h, mark)), 'G7 loss setup: reconnected and caught up'
        events = follow_values(h, mark)
        assert not any(e['kind'] == 'reset' for e in events), f'G7 leg 2 no reset after connection loss: {events}'
        assert followed_rows(h, mark) == expected, f'G7 loss: exactly M rows, no repeats: {events}'
        assert eventually(lambda: any(r.get('stream') == 'watch' and r['value']['reset']
                                     for r in records(h)[mark:])), 'G7 loss: watch resets beside resumed follow'
        assert h.status()['pid'] == pid and h.status()['restarts'] == 0, 'G7 loss: same program stays alive'
        assert followed_rows(h) == seqs + [expected[0] - 1] + expected, 'G7 loss: no row repeated across cut'
        print('G7 leg 2 connection resume PASS', flush=True)
    finally:
        close_wire_host(h)


def g7_restart(suite, broken):
    h, ledger, seqs = follow_start(suite)
    try:
        assert eventually(lambda: caught_up(h)), 'G7 restart setup: first program caught up'
        assert followed_rows(h) == seqs, 'G7 restart setup: first program replayed'
        # This is the cursor actually recorded by the old hosted program.
        stored = [r['cursor'] for r in records(h) if r.get('stream') == 'follow'][-1]
        saved = h.dir / 'stored-cursor.json'
        saved.write_text(json.dumps(stored))
    finally:
        close_wire_host(h)
    expected = ledger_command(suite, ledger, 'append', 3)['seqs']
    h = follow_host(suite, ledger, json.loads(saved.read_text()), broken)
    try:
        assert eventually(lambda: caught_up(h)), 'G7 restart setup: new program caught up'
        events = follow_values(h)
        assert not any(e['kind'] == 'reset' for e in events), f'G7 leg 3 no reset after kernel restart: {events}'
        assert followed_rows(h) == expected, f'G7 restart: exactly K rows after stored cursor: {events}'
        assert events[-1]['cursor']['incarnation'] == stored['incarnation'], 'G7 restart: ledger incarnation survives'
        print('G7 leg 3 stored cursor restart PASS', flush=True)
    finally:
        close_wire_host(h)


def g7_lag(suite):
    h, ledger, seqs = follow_start(suite)
    try:
        assert eventually(lambda: caught_up(h)), 'G7 lag setup: replay caught up'
        stall = h.dir / 'stall'
        stall.touch()
        ledger_command(suite, ledger, 'append', 1)
        assert eventually(lambda: seen(h, 'stalled')), 'G7 lag setup: loop stalled'
        mark = len(records(h))
        h.proxy.cut()
        floor = ledger_command(suite, ledger, 'append', 3)['seqs'][-1]
        ledger_command(suite, ledger, 'prune', floor)
        stall.unlink()
        assert eventually(lambda: caught_up(h, mark)), 'G7 lag: fresh subscription catches up'
        events = follow_values(h, mark)
        resets = [e for e in events if e['kind'] == 'reset']
        assert len(resets) == 1 and resets[0]['details']['floor'] == floor and resets[0]['row'] is None \
            and resets[0]['cursor']['seq'] == floor, f'G7 lag: one reset with floor and fresh cursor: {events}'
        expected = ledger_command(suite, ledger, 'append', 1)['seqs']
        assert eventually(lambda: followed_rows(h, mark) == expected), 'G7 lag: every row after reset cursor arrives'
        assert len([e for e in follow_values(h, mark) if e['kind'] == 'reset']) == 1, 'G7 lag: reset emitted once'
        print('G7 leg 4 lag reset and source_unknown PASS', flush=True)
    finally:
        close_wire_host(h)


def g7(suite, broken):
    if not broken:
        g7_connection(suite, False)
        g7_restart(suite, False)
        g7_lag(suite)
        return
    failures = []
    for run, claim in ((g7_connection, 'G7 leg 2 no reset'), (g7_restart, 'G7 leg 3 no reset')):
        try:
            run(suite, True)
        except AssertionError as error:
            assert str(error).startswith(claim), f'G7 lag_resume failed during setup, not {claim}: {error}'
            failures.append(str(error))
        else:
            raise AssertionError(f'G7 lag_resume did not break {claim}')
    raise AssertionError('G7 no reset: ' + '; '.join(failures))


def g2_watch(suite, broken):
    h = wire_host(suite, 'idle', deadline=1500, untick=broken)
    try:
        first = eventually(lambda: seen(h, 'change'), 10)
        assert first and first[0]['change']['reset'], 'G2-watch setup: the program watches'
        pid = first[0]['pid']
        time.sleep(4.5)
        status = h.status()
        assert status['state'] == 'running' and status['restarts'] == 0 and status['pid'] == pid, \
            f'G2-watch a program idle on a quiet watch is not restarted: {status}'
    finally:
        close_wire_host(h)


def g2_call(suite, broken):
    h = wire_host(suite, 'held', deadline=1500, proxy={'hold': True}, timeout=4.5, untick=broken)
    try:
        calling = eventually(lambda: seen(h, 'calling'), 10)
        assert calling, 'G2-call setup: the program made its call'
        pid = calling[0]['pid']
        held = eventually(lambda: seen(h, 'held'), 8)
        status = h.status()
        assert held and held[0] == dict(held[0], pid=pid, held='CallTimeout') and status['restarts'] == 0 \
            and status['pid'] == pid, \
            f'G2-call a program waiting on a call held past the deadline is not restarted: {status} {held}'
    finally:
        close_wire_host(h)




WORKER_PROGRAM = r'''import sys
from cardo import worker, wire


def loud(args):
    print("stray print")
    return {"ok": True}


def boom(args):
    raise ValueError("x")


def refuse(args):
    raise wire.Refused("no", {"why": 1}, code="demo_refused")


def custom(exc):
    if isinstance(exc, worker.InvalidResult):
        return {"code": "product_contract", "message": str(exc), "details": {}}
    return {"code": "product_failed", "message": str(exc), "details": {}, "python_type": "Custom"}


worker.serve({"loud": loud, "boom": boom, "refuse": refuse, "nan": lambda args: float("nan")},
             to_error=custom if "--custom" in sys.argv else None)
'''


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


CALL_PROGRAM = r'''import os, time
from cardo import wire, operations, operation, Refusal
from wire_program import record, connect


@operation('probe.echo', effect='read', graph=None, example={'data': {}})
def echo(data: dict = {}) -> dict:
    """Echo data from this incarnation.

    :param data: The data to return.
    """
    return {'args': data, 'pid': os.getpid()}


@operation('probe.boom', effect='read', graph=None)
def boom() -> dict:
    """Refuse with the program's own error code."""
    raise Refusal('handler_own_code', 'handler error', 'change the request')


@operation('probe.sleep', effect='read', graph=None, example={'seconds': 0})
def sleep(seconds: float) -> str:
    """Wait on the serve thread.

    :param seconds: How long the handler waits.
    """
    record(p, sleeping=True)
    time.sleep(seconds)
    return 'late'


@operation('probe.inspect', effect='read', graph=None)
def inspect() -> dict:
    """Read while the main loop has stopped making progress."""
    with wire.connect(p.config['socket'], program=p) as own:
        return own.call('graph.inspect', {'graph': p.config['document']})


def main(program):
    global p
    p = program
    cfg = p.config
    client = connect(p, cfg)
    try:
        client.call('graph.open', {'graph': cfg['document'],
                                    'durability': {'mode': 'explicit_save', 'path': cfg['path']}})
    except operations.GraphOpen:
        pass
    record(p, served=True)
    if cfg['mode'] == 'hang':
        while True: time.sleep(.02)
    for change in client.watch(cfg['document'], type='metric'):
        record(p, change=change._asdict())
'''


def call_host(suite, mode='watch', deadline=1500):
    return Host(suite, mode, deadline=deadline, program='call_program', setup=lambda h: {
        'socket': str(h.socket), 'document': 'call-doc', 'path': str(h.dir / 'doc.cardo.json'),
        'release': str(h.dir / 'release')})


def served_call(h, op, args=None, deadline=1000):
    raw = Raw(h.socket)
    try:
        reply = raw.call('proof.program_call', {'op': 'probe.' + op,
            'args': {'data': args or {}} if op == 'echo' else args or {}, 'deadline_ms': deadline})
        assert reply.get('ok'), f'G6 call host operation answers an outcome: {reply}'
        return reply['result']
    finally:
        raw.file.close()
        raw.sock.close()


def g6_result(suite, broken=False):
    h = call_host(suite)
    try:
        assert h.running(), 'G6 call program running'
        reply = served_call(h, 'echo', {'n': [1, None]})
        assert reply == {'ok': True, 'result': {'args': {'n': [1, None]}, 'pid': h.status()['pid']}}, \
            f'G6 served result: {reply}'
        reply = served_call(h, 'boom')
        assert reply == {'ok': False, 'error': {'code': 'handler_own_code', 'message': 'handler error',
                         'details': {'violations': [{'path': '', 'rule': 'handler_own_code',
                            'message': 'handler error', 'fix': 'change the request'}]}}}, f'G6 handler error unchanged: {reply}'
        reply = served_call(h, 'missing')
        assert not reply['ok'] and reply['error']['code'] == 'unknown_operation', f'G6 unknown operation: {reply}'
    finally: h.close()


def g6_early(suite, broken=False):
    h = call_host(suite)
    try:
        assert h.running(), 'G6 decorators registered before running'
        reply = served_call(h, 'echo', {'early': True})
        assert reply.get('ok') and reply['result']['args'] == {'early': True}, \
            f'G6 declaration is callable at startup: {reply}'
    finally:
        h.close()


def g6_timeout(suite, broken=False):
    h = call_host(suite)
    replies = []
    thread = threading.Thread(target=lambda: replies.append(served_call(h, 'sleep', {'seconds': 5}, deadline=1200)))
    raw = None
    try:
        assert h.running(), 'G6 timeout program running'
        assert eventually(lambda: seen(h, 'change')), 'G6 program watching before handler sleep'
        thread.start()
        sleeping = eventually(lambda: seen(h, 'sleeping'))
        assert sleeping, f'G6 sleeping handler starts: {replies}'
        raw = Raw(h.socket)
        receipt = raw.put('call-doc', 'during-sleep', {'n': 1})['receipt']['receipt_id']
        change = eventually(lambda: [r for r in seen(h, 'change', pid=sleeping[0]['pid'])
                                    if r['change']['receipt_id'] == receipt], 1)
        assert change, 'G6 watch delivers commit during handler sleep'
        thread.join(4)
        assert replies == [{'ok': False, 'error': {'code': 'call_timeout'}}], f'G6 call deadline: {replies}'
        assert eventually(lambda: h.status()['reason'] == 'call_timeout', .5), 'G6 timeout restarts with call_timeout'
    finally:
        if raw: raw.file.close(); raw.sock.close()
        h.close()
        if thread.ident: thread.join(5)


def g6_restart(suite, broken=False):
    h = call_host(suite)
    try:
        first = h.running()
        assert first, 'G6 restart program running'
        reply = served_call(h, 'sleep', {'seconds': 5}, deadline=200)
        assert reply == {'ok': False, 'error': {'code': 'call_timeout'}}, f'G6 timeout before backoff: {reply}'
        reply = served_call(h, 'echo')
        assert reply == {'ok': False, 'error': {'code': 'program_unavailable'}}, f'G6 unavailable in backoff: {reply}'
        second = eventually(lambda: s if (s := h.status())['state'] == 'running'
                            and s['pid'] != first['pid'] else None)
        assert second, 'G6 new child running'
        reply = served_call(h, 'echo')
        assert reply == {'ok': True, 'result': {'args': {}, 'pid': second['pid']}}, f'G6 new child answers: {reply}'
    finally: h.close()


def g6_silent(suite, broken=False):
    # Red deliberately disables liveness. Everything else, including the
    # served wire calls, still runs; the final G6 assertion must fail.
    h = call_host(suite, 'hang', deadline=0 if broken else 1500)
    try:
        assert h.running(), 'G6 silence program running'
        replies = []
        end = time.monotonic() + 2.6
        while time.monotonic() < end:
            reply = served_call(h, 'inspect', deadline=500)
            replies.append(reply)
            if h.status()['reason'] == 'silent': break
            time.sleep(.04)
        assert any(r.get('ok') for r in replies), 'G6 handler wire client answered while main hung'
        assert eventually(lambda: h.status()['reason'] == 'silent', .3), 'G6 handler replies cannot hide silent loop'
    finally: h.close()


def g6(suite, broken):
    if broken:
        return g6_silent(suite, True)
    for claim in (g6_result, g6_early, g6_timeout, g6_restart, g6_silent):
        claim(suite)
        print(claim.__name__, 'PASS', flush=True)


# What each wire-side gate's red leg breaks.
def live_case(claim):
    def check(suite, broken):
        from program_discovery import run
        return run(suite, claim, broken)
    return check


WIRE_BREAKS = {
    'discovery-start': 'proxy hides program contributions from discovery',
    'discovery-warm': 'proxy drops a restarted program from discovery',
    'discovery-client': 'proxy freezes reply generations',
    'discovery-tools': 'tool converter returns properties/required that differ from discovery',
    'G7': 'lag_resume refuses every ledger subscribe carrying after; legs 2 and 3 must fail no reset',
    'G6': 'disable the host liveness deadline while handlers keep answering',
    'G2-watch': 'the program connects without program=, so its waits write no alive line',
    'G2-call': 'the program connects without program=, so its waits write no alive line',
    'G4': 'the proxy swallows the lag event and holds the connection',
}

# Each wire-side gate's red leg must fail on this claim, not on its setup.
WIRE_GATES = {
    'discovery-start': (live_case('start'), 'discovery start: contribution is declared'),
    'discovery-warm': (live_case('warm'), 'discovery warm: restarted program operations remain in discovery'),
    'discovery-client': (live_case('client'), 'discovery client: refreshes after generation move'),
    'discovery-tools': (live_case('tools'), 'discovery tools: required and properties match declaration'),
    'G7': (g7, 'G7 no reset:'),
    'G6': (g6, 'G6 handler replies cannot hide silent loop'),
    'G2-watch': (g2_watch, 'G2-watch a program idle on a quiet watch is not restarted'),
    'G2-call': (g2_call, 'G2-call a program waiting on a call held past the deadline is not restarted'),
    'G4': (g4, 'G4 after lag the next reset equals graph.query at its fence'),
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    parser.add_argument('--workdir', required=True)
    parser.add_argument('--prove-red', action='store_true')
    parser.add_argument('--log-dir')
    args = parser.parse_args()
    suite = Suite(args.binary, args.workdir)
    if args.prove_red:
        log = Path(args.log_dir or args.workdir)
        log.mkdir(parents=True, exist_ok=True)

    def plain(name, run):
        def job():
            run(suite)
            print(name, 'PASS', flush=True)
            return {'green': 'PASS'}
        return name, job

    def wire_gate(gate, run, claim):
        def job():
            run(suite, False)
            print(gate, 'PASS', flush=True)
            result = {'green': 'PASS'}
            if args.prove_red:
                try:
                    run(suite, True)
                except AssertionError as error:
                    assert str(error).startswith(claim), f'{gate} red failed on {error!r}, not on its claim {claim!r}'
                    (log / (gate + '.red.log')).write_text(json.dumps(
                        {'gate': gate, 'break': WIRE_BREAKS[gate], 'went_red': True, 'claim': claim,
                         'failure': str(error)}, indent=2) + '\n')
                    result['red'] = str(error)
                    print(gate, 'RED:', error, flush=True)
                else:
                    raise AssertionError(gate + ' break did not fail')
            return result
        return gate, job

    def process_gate(gate):
        run = getattr(suite, gate.lower())

        def job():
            run(False)
            print(gate, 'PASS', flush=True)
            result = {'green': 'PASS'}
            if args.prove_red:
                try: run(True)
                except AssertionError as error:
                    claim = 'G1 child host SIGKILL: child is gone' if gate == 'G1_child' else gate
                    assert str(error).startswith(claim), f'{gate} failed during setup: {error}'
                    (log / (gate + '.red.log')).write_text(str(error) + '\n')
                    result['red'] = str(error)
                    print(gate, 'RED:', error, flush=True)
                else: raise AssertionError(gate + ' break did not fail')
            return result
        return gate, job

    # Every gate serves its own hosts in its own directories, so they all run
    # at once; each gate's red leg still follows its green one. The first
    # failure, in this order, fails the suite once every gate has ended.
    jobs = [plain('worker', worker_loop), plain('wait-nothing', wait_nothing),
            plain('long-host-kill-child', lambda s: long_suite.long_host_kill(
                s.binary, s.work / 'long-host-kill', env=s.env))]
    jobs += [wire_gate(gate, run, claim) for gate, (run, claim) in WIRE_GATES.items()]
    jobs += [process_gate(gate) for gate in ['G1', 'G1_child', 'G2', 'G3', 'G5']]
    outcomes = harness.run_jobs(jobs, range(len(jobs)), lambda _, job: job[1]())
    results = {name: outcome for (name, _), outcome in zip(jobs, outcomes)}
    (suite.work / 'result.json').write_text(json.dumps(results, indent=2) + '\n')

if __name__ == '__main__': main()
