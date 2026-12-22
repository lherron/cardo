#!/usr/bin/env python3
"""Real reference-host attribution acceptance; --binary PATH --out DIR.

Failure cases: legacy envelopes rejected; invalid attribution refused; refusal
logged as success; a routing or subscribed request omitted; subscriptions logged
per event or without lifetime; sampling merges callers or hides failures; worker
inherits the parent's caller instead of its host's component name.
"""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--out', required=True)
    args = parser.parse_args()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    transcript = []
    with tempfile.TemporaryDirectory(prefix='cardo-caller-', dir='/tmp') as scratch:
        root = Path(scratch)
        path = str(root / 'host.sock')
        with (out / 'host.log').open('w') as log:
            host = subprocess.Popen([args.binary, 'serve', '--socket', path, '--root', str(root / 'host')],
                                    stdout=log, stderr=log,
                                    env={**os.environ, 'CARDO_CALLER': 'wrong-parent',
                                         'PRAESIDIUM_CALLER': 'wrong-parent'})
            sockets = []
            try:
                for _ in range(200):
                    if Path(path).exists():
                        break
                    assert host.poll() is None, 'reference host exited'
                    time.sleep(.05)

                def connect():
                    sock = socket.socket(socket.AF_UNIX)
                    sock.settimeout(10)
                    sock.connect(path)
                    sockets.append(sock)
                    return sock.makefile('rw')

                def call(wire, op, values=None, **fields):
                    request = {'id': len(transcript), 'op': op, 'args': values or {}, **fields}
                    wire.write(json.dumps(request) + '\n')
                    wire.flush()
                    response = json.loads(wire.readline())
                    transcript.append({'request': request, 'response': response})
                    return response

                wire = connect()
                assert call(wire, 'registry.discover')['ok']
                assert call(wire, 'registry.discover', client='acceptance/1', caller='bad caller')['ok']
                assert call(wire, 'registry.discover', client='acceptance/1', caller=123)['ok']
                assert not call(wire, 'no.such.op', client='acceptance/1', caller='suite')['ok']
                for caller in ['suite-a', 'suite-b']:
                    for _ in range(3):
                        assert call(wire, 'perf.snapshot', client='acceptance/1', caller=caller)['ok']
                sample_deadline = time.monotonic() + 61
                while time.monotonic() < sample_deadline:
                    time.sleep(.5)
                for caller in ['suite-a', 'suite-b']:
                    assert call(wire, 'perf.snapshot', client='acceptance/1', caller=caller)['ok']
                assert not call(wire, 'perf.snapshot', {'extra': True}, client='acceptance/1', caller='suite-a')['ok']
                stream = connect()
                assert call(stream, 'events.subscribe', client='acceptance/1', caller='stream')['ok']
                assert not call(stream, 'perf.snapshot', client='acceptance/1', caller='stream')['ok']
                stream.close()
                sockets[-1].close()
                opened = call(wire, 'graph.open', {'graph': 'caller-proof',
                    'durability': {'mode': 'explicit_save', 'path': str(root / 'doc.json')}})
                assert opened['ok'], opened
                result = opened['result']
                marker = root / 'worker.marker'
                stamped = call(wire, 'nvext.stamp', {'target': {'fence': {'kind': 'whole_graph',
                    'graph': 'caller-proof', 'session': result['session'], 'revision': result['revision']}},
                    'id': 'stamp', 'marker': str(marker)})
                assert stamped['ok'], stamped
                worker = json.loads(marker.read_text())
                assert worker['caller'] == 'cardo-proof', worker
                transcript.append({'worker': worker})
                wire.close()
                for sock in sockets:
                    sock.close()
            finally:
                host.terminate()
                host.wait(timeout=15)
        lines = []
        for line in kernel_log(root / 'host', out / 'host-kernel.jsonl').read_text().splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if value.get('component') == 'rpc':
                lines.append(value)
        requests = [line for line in lines if line['event'] == 'rpc.request']
        assert len(requests) == 12, requests
        assert any(line['data']['client'] == 'unknown' and line['data']['caller'] == 'unknown' for line in requests)
        assert sum(line['data']['caller'] == 'invalid' for line in requests) == 2
        assert any(line['data']['op'] == 'no.such.op' and line['level'] == 'warn' for line in requests)
        for caller in ['suite-a', 'suite-b']:
            sampled = [line for line in requests if line['data']['op'] == 'perf.snapshot'
                       and line['data']['caller'] == caller and line['data']['outcome'] == 'ok']
            assert len(sampled) == 2 and sampled[-1]['data']['suppressed'] == 2, sampled
        assert any(line['data']['op'] == 'perf.snapshot' and line['data']['outcome'] != 'ok' for line in requests)
        streams = [line for line in lines if line['event'].startswith('rpc.stream.')]
        assert [line['event'] for line in streams] == ['rpc.stream.open', 'rpc.stream.close'], streams
        assert streams[-1]['data']['durationMs'] > 0
        assert all({'listener', 'op', 'outcome', 'durationMs', 'client', 'caller'} <= line['data'].keys() for line in lines)
        transcript.extend(lines)
        routed_acceptance(args.binary, root, out, transcript)
        effect_acceptance(args.binary, root, out, transcript)
        effect_sink_acceptance(args.binary, root, out, transcript)
    (out / 'transcript.jsonl').write_text(''.join(json.dumps(line) + '\n' for line in transcript))
    print(f'PASS caller standard: {out / "transcript.jsonl"}')


def kernel_log(root, copy):
    """A kernel writes its request lines to its log under its root; keep a copy."""
    copy.write_bytes((root / 'logs/cardo-proof/kernel.log').read_bytes())
    return copy


def wait_rpc_requests(path, count):
    # Standalone routed/effect fixtures may exit on SIGTERM while a request's
    # scope-bound logger is still writing. Await complete JSON before teardown.
    deadline = time.monotonic() + 5
    while True:
        try:
            lines = [json.loads(line) for line in path.read_text().splitlines() if line.startswith('{')]
        except (FileNotFoundError, ValueError):
            lines = []
        if sum(line.get('event') == 'rpc.request' for line in lines) >= count:
            return
        assert time.monotonic() < deadline, f'{path.name}: complete rpc.request lines did not arrive'
        time.sleep(.01)


def routed_acceptance(binary, root, out, transcript):
    path = str(root / 'routed.sock')
    with (out / 'routed.log').open('w') as log:
        host = subprocess.Popen([binary, 'serve', '--socket', path, '--routed', '--no-default',
                                 '--root', str(root / 'routed')],
                                stdout=log, stderr=log)
        try:
            for _ in range(200):
                if Path(path).exists():
                    break
                assert host.poll() is None, 'routed host exited'
                time.sleep(.05)
            sock = socket.socket(socket.AF_UNIX)
            sock.settimeout(10)
            sock.connect(path)
            with sock, sock.makefile('rw') as wire:
                for op in ['owner.list', 'perf.snapshot', 'session.shutdown']:
                    request = {'op': op, 'client': 'acceptance/1', 'caller': 'routed-suite'}
                    wire.write(json.dumps(request) + '\n')
                    wire.flush()
                    reply = json.loads(wire.readline())
                    assert reply['ok'] == (op != 'perf.snapshot'), reply
                    transcript.append({'request': request, 'response': reply})
            wait_rpc_requests(root / 'routed/logs/cardo-proof/kernel.log', 3)
        finally:
            host.terminate()
            host.wait(timeout=15)
    logs = [json.loads(line) for line in kernel_log(root / 'routed', out / 'routed-kernel.jsonl').read_text().splitlines()
            if line.startswith('{')]
    requests = [line for line in logs if line.get('event') == 'rpc.request']
    assert len(requests) == 3, requests
    assert [line['data']['outcome'] for line in requests] == ['ok', 'owner_required', 'ok'], requests
    assert all(line['data']['caller'] == 'routed-suite' for line in requests)
    transcript.extend(requests)


def effect_acceptance(binary, root, out, transcript):
    path = str(root / 'effect.sock')
    with (out / 'effect.log').open('w') as log:
        host = subprocess.Popen([binary, 'serve', '--agent-socket', path], stdout=log, stderr=log)
        try:
            for _ in range(200):
                if Path(path).exists():
                    break
                assert host.poll() is None, 'effect host exited'
                time.sleep(.05)
            sock = socket.socket(socket.AF_UNIX)
            sock.settimeout(10)
            sock.connect(path)
            with sock, sock.makefile('rw') as wire:
                for attribution in [{}, {'client': 'acceptance/1', 'caller': 'effect-suite'},
                                    {'client': 'acceptance/1', 'caller': 'bad caller'}]:
                    request = {'id': len(transcript), 'op': 'action.unresolved', **attribution}
                    wire.write(json.dumps(request) + '\n')
                    wire.flush()
                    reply = json.loads(wire.readline())
                    assert reply['ok'], reply
                    transcript.append({'request': request, 'response': reply})
                wire.write(json.dumps({'op': 'no.such.op', 'client': 'acceptance/1', 'caller': 'effect-suite'}) + '\n')
                wire.flush()
                assert not json.loads(wire.readline())['ok']
            sock = socket.socket(socket.AF_UNIX)
            sock.settimeout(10)
            sock.connect(path)
            with sock, sock.makefile('rw') as wire:
                for op in ['events.subscribe', 'action.unresolved']:
                    wire.write(json.dumps({'op': op, 'client': 'acceptance/1', 'caller': 'effect-stream'}) + '\n')
                    wire.flush()
                    reply = json.loads(wire.readline())
                    assert reply['ok'] == (op == 'events.subscribe'), reply
            # Wait for the scope-bound stream close before terminating this
            # standalone effect server (it has no cardo-app signal teardown).
            deadline = time.monotonic() + 5
            while 'rpc.stream.close' not in (out / 'effect.log').read_text():
                assert time.monotonic() < deadline, 'effect stream did not close'
                time.sleep(.05)
        finally:
            host.terminate()
            host.wait(timeout=15)
    logs = [json.loads(line) for line in (out / 'effect.log').read_text().splitlines()
            if line.startswith('{')]
    logs = [line for line in logs if line.get('component') == 'rpc']
    requests = [line for line in logs if line['event'] == 'rpc.request']
    assert len(requests) == 5, requests
    assert any(line['data']['caller'] == 'unknown' for line in requests)
    assert any(line['data']['caller'] == 'invalid' for line in requests)
    assert sum(line['level'] == 'warn' for line in requests) == 2
    assert [line['event'] for line in logs if line['event'].startswith('rpc.stream.')] == [
        'rpc.stream.open', 'rpc.stream.close']
    assert all(line['data']['listener'] == 'effect' for line in logs)
    transcript.extend(logs)


def effect_sink_acceptance(binary, root, out, transcript):
    """The host routes effect JSON lines, retaining the attribution envelope.

    Default stderr is covered by effect_acceptance above. A configured sink
    must receive the request once and must not also emit it to stderr.
    """
    path = str(root / 'sink.sock')
    sink = out / 'effect-sink.jsonl'
    with (out / 'effect-sink-stderr.log').open('w') as log:
        host = subprocess.Popen([binary, 'serve', '--agent-socket', path], stdout=log, stderr=log,
                                env={**os.environ, 'CARDO_PROOF_EFFECT_LOG': str(sink)})
        try:
            for _ in range(200):
                if Path(path).exists():
                    break
                assert host.poll() is None, 'effect sink host exited'
                time.sleep(.05)
            sock = socket.socket(socket.AF_UNIX)
            sock.settimeout(10)
            sock.connect(path)
            with sock, sock.makefile('rw') as wire:
                request = {'id': 'sink', 'op': 'action.unresolved',
                           'client': 'acceptance/1', 'caller': 'effect-sink-suite'}
                wire.write(json.dumps(request) + '\n')
                wire.flush()
                reply = json.loads(wire.readline())
                assert reply['ok'], reply
                transcript.append({'request': request, 'response': reply})
            wait_rpc_requests(sink, 1)
        finally:
            host.terminate()
            host.wait(timeout=15)
    lines = [json.loads(line) for line in sink.read_text().splitlines()]
    requests = [line for line in lines if line.get('event') == 'rpc.request']
    assert len(requests) == 1, requests
    line = requests[0]
    assert {'ts', 'level', 'component', 'event', 'data'} == line.keys(), line
    assert line['data']['client'] == 'acceptance/1' and line['data']['caller'] == 'effect-sink-suite', line
    assert line['data']['listener'] == 'effect' and line['data']['outcome'] == 'ok', line
    assert 'rpc.request' not in (out / 'effect-sink-stderr.log').read_text(), 'configured line also went to stderr'
    transcript.extend(lines)


if __name__ == '__main__':
    main()
