#!/usr/bin/env python3
"""Long-call conformance on real per-call processes and a parts-composed owner.
All synchronization is through replies and events; timeouts are operation declarations.
"""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys

from harness import Red, check, wait_for

SOURCE = '''from cardo import operation
import os, subprocess, threading
from pathlib import Path

def hold_child(detach=False):
    child = subprocess.Popen(["/bin/sleep", "300"], start_new_session=detach)
    pidfile = Path(__file__).with_name("child.pid")
    pending = pidfile.with_suffix(".tmp")
    pending.write_text(str(child.pid))
    pending.replace(pidfile)
    child.wait()

@operation("longpy.child_cancel", graph=None, long=True, timeout=30)
def child_cancel(ctx, detach: bool = False) -> dict:
    """Hold a child until the call is cancelled.

    :param detach: Start the child in its own session.
    """
    hold_child(detach)
    return {}

@operation("longpy.child_timeout", graph=None, long=True, timeout=3)
def child_timeout(ctx) -> dict:
    """Hold a child past the long deadline."""
    hold_child()
    return {}

@operation("longpy.short_timeout", graph=None)
def short_timeout() -> dict:
    """Hold a child past the short deadline."""
    hold_child()
    return {}

@operation("longpy.block", graph=None, long=True, timeout=8)
def block(ctx) -> dict:
    """Wait until cancelled, reporting this call's process."""
    ctx.progress({"pid":os.getpid()})
    threading.Event().wait()
@operation("longpy.timeout", graph=None, long=True, timeout=0.2)
def timeout(ctx) -> dict:
    """Wait past the operation deadline."""
    ctx.progress({"pid":os.getpid()})
    threading.Event().wait()
@operation("longpy.keyed_timeout", graph=None, long=True, timeout=0.2, idempotency="key")
def keyed_timeout(ctx, key: str) -> dict:
    """Wait past the operation deadline, under an idempotency key.

    :param key: The call's idempotency key.
    """
    threading.Event().wait()
def effect_then_exit(key, die):
    with (Path(__file__).parents[2]/"effects.txt").open("a") as effects:
        effects.write(key + "\\n")
    if die:
        os._exit(3)
    return {"key": key}
@operation("longpy.keyed_effect", graph=None, idempotency="key")
def keyed_effect(key: str, die: bool = False) -> dict:
    """Record one effect outside the kernel, then answer or die.

    :param key: The call's idempotency key.
    :param die: End the handler process instead of answering.
    """
    return effect_then_exit(key, die)
@operation("longpy.keyed_long_effect", graph=None, long=True, timeout=10, idempotency="key")
def keyed_long_effect(ctx, key: str, die: bool = False) -> dict:
    """Record one effect outside the kernel, then answer or die.

    :param key: The call's idempotency key.
    :param die: End the call's process instead of answering.
    """
    return effect_then_exit(key, die)
@operation("longpy.ping", graph=None, effect="read")
def ping() -> dict:
    """Read the shared handler process identity."""
    return {"pid":os.getpid()}
'''

OTHER = '''from cardo import operation
@operation("other.ping", graph=None, effect="read")
def ping() -> dict:
    """Answer, so that loading this module changes the registry."""
    return {}
'''

class Wire:
    def __init__(self, path):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(15)
        self.socket.connect(str(path))
        self.file = self.socket.makefile('rwb', buffering=0)
        self.next = 0
    def send(self, op, args=None):
        self.next += 1
        self.file.write((json.dumps({'id':self.next,'op':op,'args':args or {},'caller':'long-suite'})+'\n').encode())
        return self.next
    def recv(self):
        line = self.file.readline()
        check(bool(line), 'connection stayed open')
        return json.loads(line)
    def call(self, op, args=None):
        id = self.send(op, args)
        reply = self.recv()
        check(reply.get('id') == id, 'reply correlation', reply)
        return reply
    def result(self, op, args=None):
        reply = self.call(op,args)
        check(reply.get('ok'), f'{op} succeeds', reply)
        return reply['result']
    def close(self):
        self.file.close(); self.socket.close()

class Host:
    def __init__(self, binary, root, mode=None, env=None):
        self.root = Path(root); self.root.mkdir(parents=True)
        self.dir = self.root/'src'; (self.dir/'operations').mkdir(parents=True)
        (self.dir/'app.json').write_text('{"name":"longpy","limits":{"long_calls":1}}')
        (self.dir/'operations/calls.py').write_text(SOURCE)
        self.log = open(self.root/'host.log','w+')
        self.pids = set()
        self.connections = []
        env = dict(os.environ if env is None else env)
        if mode: env['CARDO_RUNTIME_BREAK'] = mode
        self.process = subprocess.Popen([str(binary),'long-fixture','--root',str(self.root)],env=env,
            stdout=subprocess.PIPE,stderr=self.log,text=True)
        line = self.process.stdout.readline()
        if not line:
            self.log.seek(0); raise Red('parts host did not start: '+self.log.read())
        self.ready = json.loads(line)
        self.path = self.ready['socket']
        self.wire().result('kernel.load',{'path':str(self.dir)})
    def wire(self):
        wire = Wire(self.path); self.connections.append(wire); return wire
    def events(self):
        wire = self.wire(); wire.result('events.subscribe'); return wire
    def event(self, wire, kind, call=None):
        while True:
            event = wire.recv().get('event',{})
            if event.get('kind') == kind and (call is None or event.get('call') == call):
                if kind == 'call.progress' and event.get('value',{}).get('pid'):
                    self.pids.add(event['value']['pid'])
                return event
    def stop(self):
        # Red mode deliberately leaves a process alive; reclaim that scratch child.
        for pid in self.pids:
            parent = subprocess.run(['ps','-o','ppid=','-p',str(pid)], capture_output=True, text=True).stdout.strip()
            if parent != str(self.process.pid): continue
            try: os.kill(pid, signal.SIGKILL)
            except ProcessLookupError: pass
        for wire in self.connections: wire.close()
        if self.process.poll() is None: self.process.terminate()
        self.process.wait()
        self.process.stdout.close(); self.log.close()

def gone(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    # On Linux without an init reaper (e.g. a bare container), an exited
    # process remains a zombie and still answers kill(pid, 0) with 0.
    try:
        with open(f'/proc/{pid}/status') as status:
            for line in status:
                if line.startswith('State:'):
                    return line.split()[1] in ('Z', 'X')
    except OSError:
        pass
    return False

def ended(pid):
    # The kernel may not have reaped it yet.
    state = subprocess.run(['ps','-o','stat=','-p',str(pid)], capture_output=True, text=True).stdout.strip()
    return not state or state.startswith('Z')

def child_pid(host):
    return int((host.dir / 'operations' / 'child.pid').read_text())

def wait_child(host):
    return wait_for(
        lambda: child_pid(host) if (host.dir / 'operations' / 'child.pid').exists() else None,
        6, 'fixture child writes its pid',
    )

def clean_child(host):
    try:
        os.kill(child_pid(host), signal.SIGKILL)
    except (FileNotFoundError, ProcessLookupError):
        pass

def cancel_child(binary, root, detach=False):
    host = Host(binary, root)
    try:
        events = host.events()
        wire = host.wire()
        wire.send('longpy.child_cancel', {'detach': detach})
        started = host.event(events, 'call.started')
        pid = wait_child(host)
        check(not gone(pid), 'cancel fixture child is running', pid)
        if detach:
            check(os.getsid(pid) == pid, 'detached child leads its own session', pid)
        cancel = host.wire().result('call.cancel', {'call': started['call']})
        check(cancel['cancelled'], 'cancel was accepted', cancel)
        reply = wire.recv()
        check(reply.get('error', {}).get('code') == 'call_cancelled', 'child call was cancelled', reply)
        if detach:
            check(not gone(pid), 'cancel: child in a new session survives', pid)
        else:
            wait_for(lambda: gone(pid), 6, 'long cancel: child is gone', pid)
    finally:
        clean_child(host)
        host.stop()

def timeout_child(binary, root, operation):
    host = Host(binary, root)
    try:
        wire = host.wire()
        wire.send(operation)
        pid = wait_child(host)
        reply = wire.recv()
        check(reply.get('error', {}).get('code') == 'call_timeout', 'child call timed out', reply)
        wait_for(lambda: gone(pid), 6, operation + ': child is gone', pid)
    finally:
        clean_child(host)
        host.stop()

def long_host_kill(binary, root, env=None):
    host = Host(binary, root, env=env)
    try:
        host.wire().send('longpy.child_cancel')
        pid = wait_child(host)
        check(not gone(pid), 'host death fixture child is running', pid)
        host.process.kill()
        host.process.wait()
        wait_for(lambda: gone(pid), 6, 'long host SIGKILL: child is gone', pid)
    finally:
        clean_child(host)
        host.stop()

def refusal_fix(reply, started_read=False, keyed=False):
    error = reply['error']; details = error['details']
    violations = details.get('violations', [])
    check(len(violations) == 1, 'interrupted call has one actionable violation', reply)
    violation = violations[0]
    # The refusal's message names the operation; the violation's path does,
    # and its message does not name it again (T-14138).
    path = violation.get('path', '')
    check(path and error['message'].startswith(path + ' ') and violation.get('rule') == error['code']
          and violation.get('message') == error['message'][len(path) + 1:],
          'interrupted call violation identifies refusal', reply)
    if error['code'] == 'call_timeout':
        check('within its timeout of' in error['message'], 'a timeout names its deadline', reply)
    fix = violation.get('fix', '')
    if details['effect'] == 'unknown' and keyed:
        check('read back' in fix and 'before repeating' in fix and 'same idempotency key' in fix
              and 'idempotency_uncertain' in fix, 'uncertain effect explains readback and key replay', reply)
    elif details['effect'] == 'unknown':
        check('read back' in fix and 'before repeating' in fix and 'idempotency' not in fix,
              'uncertain effect without a key explains readback alone', reply)
    elif started_read:
        check('the read can be repeated' in fix, 'timed-out read explains safe repeat', reply)
    else:
        check('did not run' in fix and 'can be repeated' in fix,
              'no effect explains safe repeat', reply)

def held_cancel(binary, root, mode=None):
    host = Host(binary, root, mode)
    try:
        events = host.events(); wire = host.wire(); other = host.wire()
        before = other.result('longpy.ping')['pid']
        long_id = wire.send('longpy.block'); short_id = wire.send('longpy.ping')
        reply = wire.recv()
        check(reply.get('id') == short_id and reply.get('ok'), 'long-held: later request answers before held reply', reply)
        started = host.event(events,'call.started')
        check(started['caller'] == 'long-suite', 'call.started preserves caller attribution', started)
        progress = host.event(events,'call.progress',started['call'])
        pid = progress['value']['pid']
        check(pid != before, 'long process differs from shared handler', progress)
        running = other.result('call.list')['calls']
        check(any(c['call'] == started['call'] for c in running),'running call is listed',running)
        full = other.call('longpy.block')
        check(full.get('error',{}).get('code') == 'long_calls_full','one more than long_calls refuses',full)
        other.result('call.cancel',{'call':started['call']})
        check(gone(pid), 'long-cancel: cancelled process is gone', {'pid':pid})
        reply = wire.recv()
        check(reply.get('id') == long_id and reply.get('error',{}).get('code') == 'call_cancelled' and reply['error']['details']['effect'] == 'unknown', 'cancel answers with effect unknown',reply)
        refusal_fix(reply)
        ended = host.event(events,'call.ended',started['call'])
        check(ended['outcome'] == 'call_cancelled','terminal event reports cancellation',ended)
        check(other.result('longpy.ping')['pid'] == before,'cancel preserves shared handler')
    finally: host.stop()

def timeout(binary, root, mode=None):
    host = Host(binary, root, mode)
    try:
        events = host.events(); wire = host.wire()
        before = wire.result('longpy.ping')['pid']
        wire.send('longpy.timeout')
        started = host.event(events,'call.started')
        reply = wire.recv()
        check(reply.get('error',{}).get('code') == 'call_timeout' and reply['error']['details']['effect'] == 'unknown','timeout answers with effect unknown',reply)
        refusal_fix(reply)
        # Startup counts toward the deadline. A short deadline can expire before
        # the independent process emits progress; consume through the terminal
        # event rather than waiting for progress that will never arrive.
        progress = []
        while True:
            event = events.recv().get('event', {})
            if event.get('call') != started['call']:
                continue
            if event.get('kind') == 'call.progress' and event.get('value', {}).get('pid'):
                host.pids.add(event['value']['pid'])
                progress.append(event)
            if event.get('kind') == 'call.ended':
                break
        check(all(gone(event['value']['pid']) for event in progress),
              'timed-out process is gone', progress)
        after = wire.call('longpy.ping')
        check(after.get('ok') and before == after.get('result',{}).get('pid'), 'long-timeout: timeout preserves shared handler process',{'before':before,'after':after})
        keyed = wire.call('longpy.keyed_timeout', {'key': 'k1'})
        check(keyed.get('error',{}).get('code') == 'call_timeout' and keyed['error']['details']['effect'] == 'unknown', 'keyed timeout answers with effect unknown', keyed)
        refusal_fix(keyed, keyed=True)
    finally: host.stop()

def keyed_death(binary, root):
    """A process that dies holding a keyed call may have had its effect, so a
    repeat never runs. One that was dead before the request ran nothing, so
    the same key runs once."""
    host = Host(binary, root)
    effects = host.root/'effects.txt'
    lines = lambda: effects.read_text().split() if effects.exists() else []
    try:
        wire = host.wire()
        for op, code in (('longpy.keyed_effect', 'program_unavailable'),
                         ('longpy.keyed_long_effect', 'runtime_transport_failed')):
            died = wire.call(op, {'key': op, 'die': True})
            again = wire.call(op, {'key': op, 'die': True})
            check(lines().count(op) == 1, f'keyed-death: a repeat of {op} never runs its effect again',
                  {'effects': lines(), 'died': died, 'again': again})
            check(died.get('error',{}).get('code') == code and died['error']['details'].get('effect') == 'unknown',
                  f'{op} answers effect unknown when its process dies', died)
            check(again.get('error',{}).get('code') == 'idempotency_uncertain', f'{op} keeps its key uncertain', again)
        pid = wire.result('longpy.ping')['pid']
        os.kill(pid, signal.SIGKILL)
        wait_for(lambda: ended(pid), 5, 'the idle handler process ends')
        unsent = wire.call('longpy.keyed_effect', {'key': 'unsent'})
        check(unsent.get('error',{}).get('code') == 'program_unavailable' and unsent['error']['details'].get('effect') == 'none',
              'a call that never reached the dead process answers effect none', unsent)
        check(wire.result('longpy.keyed_effect', {'key': 'unsent'}) == {'key': 'unsent'} and lines().count('unsent') == 1,
              'its key is released, and a repeat runs once', lines())
    finally:
        host.stop()

def dead_before_registry_change(binary, root):
    """A handler process found dead while the kernel hands it the new registry
    is replaced: the module's next call runs."""
    host = Host(binary, root)
    try:
        wire = host.wire()
        pid = wire.result('longpy.ping')['pid']
        os.kill(pid, signal.SIGKILL)
        wait_for(lambda: ended(pid), 5, 'the idle handler process ends')
        other = host.root/'other'; (other/'operations').mkdir(parents=True)
        (other/'app.json').write_text('{"name":"other"}')
        (other/'operations/ping.py').write_text(OTHER)
        wire.result('kernel.load', {'path': str(other)})
        first = wire.call('longpy.keyed_effect', {'key': 'moved'})
        check(not first.get('ok') and first['error']['details'].get('effect') != 'unknown',
              'the call that finds the process dead ran nothing', first)
        again = wire.call('longpy.keyed_effect', {'key': 'moved'})
        check(again.get('ok') and (host.root/'effects.txt').read_text().split() == ['moved'],
              'dead-before-registry-change: the next call starts a fresh process', again)
    finally:
        host.stop()

def rust(binary, root):
    host = Host(binary,root)
    try:
        wire = host.wire(); other = host.wire(); events = host.events()
        wire.send('longrust.none')
        started = host.event(events,'call.started'); host.event(events,'call.progress',started['call'])
        other.result('kernel.health')
        other.result('call.cancel',{'call':started['call']})
        reply = wire.recv()
        check(reply.get('error',{}).get('code') == 'call_cancelled' and reply['error']['details']['effect'] == 'none','parts Rust handler sets cancellation effect',reply)
        refusal_fix(reply)
        reply = wire.call('longrust.timeout')
        check(reply.get('error',{}).get('code') == 'call_timeout' and reply['error']['details']['effect'] == 'none','parts Rust read times out with effect none',reply)
        refusal_fix(reply, started_read=True)
    finally: host.stop()

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binary',required=True);p.add_argument('--red-binary');p.add_argument('--workdir',required=True);p.add_argument('--log-dir');args=p.parse_args()
    binary=Path(args.binary).resolve();root=Path(args.workdir)
    green = [
        ('held-cancel', held_cancel),
        ('timeout', timeout),
        ('keyed-death', keyed_death),
        ('dead-before-registry-change', dead_before_registry_change),
        ('parts-rust', rust),
        ('cancel-child', cancel_child),
        ('cancel-detached-child', lambda binary, root: cancel_child(binary, root, detach=True)),
        ('long-timeout-child', lambda binary, root: timeout_child(binary, root, 'longpy.child_timeout')),
        ('short-timeout-child', lambda binary, root: timeout_child(binary, root, 'longpy.short_timeout')),
    ]
    for name,run in green:
        run(binary,root/name);print('PASS long-operations '+name,flush=True)
    if args.red_binary:
        for mode,run,claim in [('long_serial',held_cancel,'long-held:'),('long_cancel_leaves_process',held_cancel,'long-cancel:'),('long_timeout_restarts_handler',timeout,'long-timeout:')]:
            try: run(Path(args.red_binary).resolve(),root/mode,mode)
            except Red as error:
                check(claim in str(error),'break hits its long-operation assertion',str(error))
                if args.log_dir:
                    Path(args.log_dir).mkdir(parents=True,exist_ok=True);(Path(args.log_dir)/(mode+'.red.log')).write_text(str(error)+'\n')
                print('PASS long-operations break '+mode,flush=True)
            else: raise Red('break stayed green: '+mode)
if __name__ == '__main__':
    try: main()
    except Red as error: print('FAIL '+str(error),file=sys.stderr);sys.exit(1)
