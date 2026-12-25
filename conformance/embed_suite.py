#!/usr/bin/env python3
"""Policies an embedder must prove. Import Profile, grade from a pinned checkout.

The suite owns a private process and never adds arguments to product hooks.
Results are five {status: pass|fail|n/a, reason: ...} cells. Setup errors
raise rather than becoming class results or negative conformance proof.
"""
import argparse
from datetime import datetime
import re
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import discovery_suite as discovery
import reload_suite as reloads
from harness import Wire, Red, check, listening, wait_for

PROTOCOL_MINOR = 14

CLASSES = ('record', 'standard_ops', 'surface', 'log', 'reload')


@dataclass
class Profile:
    start: object
    stop: object
    root: Path
    mount: str
    socket: Path
    log: Path
    directory: object
    stop_supported: bool
    cli: object
    fail_start: object = None
    timeout: float = 60

    def __post_init__(self):
        for name in ('root', 'socket', 'log'):
            setattr(self, name, Path(getattr(self, name)))
        if self.directory is not None:
            self.directory = Path(self.directory)

    @property
    def record(self):
        return self.root / 'run/cardo/kernels' / (self.mount + '.json')


def launch(hook, output):
    return hook() if callable(hook) else subprocess.Popen(hook, stdout=output, stderr=output)


def stop(profile, process):
    if callable(profile.stop):
        profile.stop(process)
    else:
        subprocess.run(profile.stop, timeout=profile.timeout, check=True)
    process.wait(timeout=profile.timeout)


def record(profile, process, deadline=None):
    def snapshot():
        try:
            return json.loads(profile.record.read_text())
        except FileNotFoundError:
            return {}
    until = deadline if deadline is not None else time.monotonic() + profile.timeout
    wait_for(lambda: snapshot().get('state') == 'serving', max(0, until - time.monotonic()),
             'record: reaches serving', lambda: {'state': snapshot().get('state')})
    value = snapshot()
    check(value.get('name') == profile.mount and isinstance(value.get('app'), str) and value['app'] == profile.mount.split(':', 1)[0],
          'record: mount and app', value)
    check(value.get('socket') == str(profile.socket) and value.get('pid') == process.pid,
          'record: socket and live process pid', value)
    os.kill(value['pid'], 0)
    check(value.get('protocol') == {'major': 3, 'minor': PROTOCOL_MINOR}, 'record: protocol 3', value)
    check(isinstance(value.get('cardo'), str) and re.fullmatch(r'[0-9a-f]{7,40}', value['cardo']) is not None and
          isinstance(value.get('started_at'), str) and bool(value['started_at']) and
          isinstance(value.get('graphs'), list) and value.get('state') == 'serving',
          'record: revision, started_at, graphs and serving state', value)
    datetime.fromisoformat(value['started_at'].replace('Z', '+00:00'))
    check(all(isinstance(graph, str) for graph in value['graphs']), 'record: graph names', value['graphs'])
    answer = subprocess.run([*profile.cli, '--root', str(profile.root), profile.mount, 'status'],
                            capture_output=True, text=True, timeout=profile.timeout)
    check(answer.returncode == 0, 'record: cardo status reads the record', answer.stdout + answer.stderr)
    status = json.loads(answer.stdout)
    check(status.get('pid', status.get('record', {}).get('pid')) == process.pid,
          'record: cardo status reads this process', status)


def standard_ops(profile, wire):
    status = wire.result('kernel.status')
    check(status.get('mount') == profile.mount and isinstance(status.get('pid'), int) and
          status.get('protocol') == {'major': 3, 'minor': PROTOCOL_MINOR}, 'standard_ops: status identity', status)
    for field in ('owners', 'dirs', 'dirs_failed', 'services'):
        check(isinstance(status.get(field), list), 'standard_ops: status ' + field, status)
    # 3.10 adds `modules` (every module that serves, a refused edit beside it)
    # and `modules_failed` (only modules that serve nothing); older kernels carry only `dirs`.
    protocol = status.get('protocol') or {}
    if (protocol.get('major', 0), protocol.get('minor', 0)) >= (3, 10):
        names = lambda *lists: {row.get('name') for rows in lists for row in rows or []}
        check(isinstance(status.get('modules'), list) and isinstance(status.get('modules_failed'), list) and
              names(status['modules'], status['modules_failed']) == names(status['dirs'], status['dirs_failed']),
              'standard_ops: modules and modules_failed name the modules dirs and dirs_failed name', status)
        check(not names(status['modules']) & names(status['modules_failed']),
              'standard_ops: a module is under modules or modules_failed, not both', status)
        for row in status['modules_failed']:
            for operation in row.get('operations') or []:
                wire.refused(operation, {}, 'unknown_operation',
                             'standard_ops: a module under modules_failed answers no operation')
        record = status.get('record')
        if isinstance(record, dict) and 'dirs' in record:
            check(record.get('modules') == record['dirs'], 'standard_ops: record modules are record dirs', record)
    check(isinstance(status.get('changes'), dict) and isinstance(status.get('unavailable'), dict),
          'standard_ops: status changes and unavailable', status)
    health = wire.result('kernel.health')
    check(isinstance(health.get('ok'), bool) and all(isinstance(health.get(k), list)
          for k in ('services', 'programs', 'feeds')) and isinstance(health.get('handler_panics'), int),
          'standard_ops: health shape', health)
    check(isinstance(wire.result('perf.snapshot'), dict), 'standard_ops: perf snapshot')
    if not profile.stop_supported:
        policy = status.get('stop') or {}
        check(policy.get('supported') is False and isinstance(policy.get('fix'), str) and policy['fix'],
              'standard_ops: unsupported stop advertised with fix', policy)
        error = wire.refused('kernel.stop', {}, 'stop_unsupported', 'standard_ops: unsupported stop')
        discovery.refusal_shape(error)
        check(any(v['fix'] for v in error['details']['violations']), 'standard_ops: stop fix', error)


def log(profile):
    lines = profile.log.read_text().splitlines()
    check(bool(lines), 'log: kernel wrote JSON lines')
    for number, line in enumerate(lines, 1):
        try:
            value = json.loads(line)
        except ValueError:
            raise Red(f'log: JSON object on line {number}: {line[:200]}')
        check(isinstance(value, dict) and all(isinstance(value.get(k), str) and value[k]
              for k in ('ts', 'level', 'component', 'event')) and isinstance(value.get('data'), dict),
              f'log: line shape at {number}', value)


def grade(profile, workdir):
    """Start and stop one private host; save and return the five class cells."""
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    results = {}
    def cell(name, run):
        try:
            run()
            results[name] = {'status': 'pass', 'reason': 'assertions held'}
        except Exception as error:  # malformed product responses also fail their class
            results[name] = {'status': 'fail', 'reason': f'{type(error).__name__}: {error}'}
    process = None
    with (workdir / 'host.out').open('w') as output:
        try:
            deadline = time.monotonic() + profile.timeout
            process = launch(profile.start, output)
            def ready():
                check(process.poll() is None, 'setup: host remains running', process.returncode)
                try:
                    wire = Wire(str(profile.socket), timeout=profile.timeout)
                    wire.close()
                    return True
                except OSError:
                    return False
            wait_for(ready, max(0, deadline - time.monotonic()), 'setup: socket serves')
            cell('record', lambda: record(profile, process, deadline))
            def over_socket(fn):
                wire = Wire(str(profile.socket), timeout=profile.timeout)
                try:
                    fn(wire)
                finally:
                    wire.close()
            cell('standard_ops', lambda: over_socket(lambda w: standard_ops(profile, w)))
            cell('surface', lambda: over_socket(discovery.surface))
            if profile.directory is None:
                results['reload'] = {'status': 'n/a', 'reason': 'no directory'}
            else:
                cell('reload', lambda: reloads.hot(str(profile.socket), str(profile.directory), profile.timeout))
            stop(profile, process)
            def removed():
                wait_for(lambda: not profile.record.exists(), profile.timeout,
                         'record: removed after product stop', str(profile.record))
            if results['record']['status'] == 'pass':
                cell('record', removed)
            if profile.stop_supported:
                observed = {}
                def wire_stop():
                    child = launch(profile.start, output)
                    try:
                        wait_for(lambda: profile.record.exists() and json.loads(profile.record.read_text()).get('state') == 'serving',
                                 profile.timeout, 'setup: stop probe serves')
                        wire = Wire(str(profile.socket), profile.timeout)
                        try:
                            result = wire.result('kernel.stop')
                            check(result.get('stopping') is True, 'standard_ops: stop acknowledges', result)
                        finally:
                            wire.close()
                        def stopped():
                            if profile.record.exists():
                                return False
                            try:
                                probe = Wire(str(profile.socket), min(profile.timeout, 1))
                            except (ConnectionRefusedError, FileNotFoundError):
                                return True
                            else:
                                probe.close()
                                return False
                        wait_for(stopped, profile.timeout, 'standard_ops: wire stop closes socket and removes record')
                        observed['host_survived_wire_stop'] = child.poll() is None
                        if child.poll() is not None:
                            check(child.returncode == 0, 'standard_ops: stopped host exits cleanly', child.returncode)
                    finally:
                        if child.poll() is None:
                            stop(profile, child)
                if results['standard_ops']['status'] == 'pass':
                    cell('standard_ops', wire_stop)
                    results['standard_ops'].update(observed)
            if profile.fail_start is None:
                results['record']['failed_start'] = 'n/a: no failed-start hook'
            else:
                def failed():
                    child = launch(profile.fail_start, output)
                    try:
                        wait_for(lambda: profile.record.exists() and json.loads(profile.record.read_text()).get('state') == 'failed',
                                 profile.timeout, 'record: failed start is recorded')
                        failure = json.loads(profile.record.read_text()).get('failure') or {}
                        check(all(isinstance(failure.get(k), str) and failure[k] for k in ('code', 'message', 'fix', 'log')),
                              'record: failed start carries code message fix log', failure)
                        answer = subprocess.run([*profile.cli, '--root', str(profile.root), profile.mount, 'status'],
                            capture_output=True, text=True, timeout=profile.timeout)
                        status = json.loads(answer.stdout)
                        check(answer.returncode != 0 and status.get('state') == 'failed',
                              'record: cardo status reads failed record', status)
                    finally:
                        if child.poll() is None:
                            stop(profile, child)
                if results['record']['status'] == 'pass':
                    cell('record', failed)
            cell('log', lambda: log(profile))
        finally:
            if process is not None and process.poll() is None:
                try:
                    stop(profile, process)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=profile.timeout)
    results = {name: results[name] for name in CLASSES}
    (workdir / 'result.json').write_text(json.dumps(results, indent=2) + '\n')
    return results


def reference_profile(binary, cli, root, parts=False, surface_stop=False):
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    mount = 'caller-fixture'
    return Profile(
        start=[str(binary), 'caller-fixture', *(['--parts'] if parts else []),
               *(['--surface-stop'] if surface_stop else []),
               '--root', str(root), '--socket', str(root / 's')],
        stop=lambda p: p.terminate(), root=root, mount=mount, socket=root / 's',
        log=root / 'logs' / mount / 'kernel.log', directory=root / 'src/rl',
        stop_supported=not parts or surface_stop, cli=[str(cli)],
        fail_start=[str(binary), 'caller-fixture', *(['--parts'] if parts else []),
                    '--root', str(root), '--socket', str(root / 's'), '--fail-start'])


def prove_red(binary, cli, workdir, logdir=None):
    """Break each external observation after successful host startup."""
    failures = 0
    claims = {'record': 'record: protocol 3', 'standard_ops': 'standard_ops: status identity',
              'surface': 'surface: card within budget', 'log': 'log: JSON object', 'reload': reloads.RED_CLAIM}
    for name in CLASSES:
        root = Path(workdir) / name
        profile = reference_profile(binary, cli, root)
        proxy = None
        with (root / 'red-host.out').open('w') as output:
            process = launch(profile.start, output)
            try:
                wait_for(lambda: profile.record.exists() and json.loads(profile.record.read_text()).get('state') == 'serving',
                         profile.timeout, 'setup: red host serves')
                if name in ('standard_ops', 'surface', 'reload'):
                    mode = {'standard_ops': 'embed_status', 'surface': 'card_budget', 'reload': 'hot_replace'}[name]
                    path = str(root / 'proxy')
                    proxy = subprocess.Popen([sys.executable, str(HERE / 'break_proxy.py'), '--listen', path,
                        '--upstream', str(profile.socket), '--protocol', '3', '--write-op', 'node.set', '--mode', mode],
                        stdout=output, stderr=output)
                    wait_for(lambda: listening(path), profile.timeout, 'setup: break proxy serves')
                try:
                    if name == 'record':
                        value = json.loads(profile.record.read_text()); value['protocol']['major'] = 2
                        profile.record.write_text(json.dumps(value))
                        record(profile, process)
                    elif name == 'log':
                        with profile.log.open('a') as log_output:
                            log_output.write('broken JSON\n')
                        log(profile)
                    elif name == 'reload':
                        reloads.hot(path, str(profile.directory), profile.timeout, str(profile.socket))
                    else:
                        wire = Wire(path, profile.timeout)
                        try:
                            standard_ops(profile, wire) if name == 'standard_ops' else discovery.surface(wire)
                        finally:
                            wire.close()
                except (Red, AssertionError) as error:
                    went_red = claims[name] in str(error)
                    reason = str(error)
                else:
                    went_red, reason = False, 'assertions held'
                destination = Path(logdir) if logdir else root
                destination.mkdir(parents=True, exist_ok=True)
                (destination / (name + '.red.json')).write_text(json.dumps({'class': name, 'went_red': went_red,
                    'claim': claims[name], 'reason': reason}, indent=2) + '\n')
                print(('PASS' if went_red else 'FAIL') + ' red ' + name + ': ' + reason[:200], flush=True)
                failures += not went_red
            finally:
                if proxy is not None:
                    proxy.terminate(); proxy.wait(timeout=profile.timeout)
                if process.poll() is None:
                    stop(profile, process)
    return failures


def prove_record_readiness(binary, cli, workdir, logdir=None):
    """A serving socket may precede publication of its serving record."""
    destination = Path(logdir or workdir)
    destination.mkdir(parents=True, exist_ok=True)
    delayed = reference_profile(binary, cli, Path(workdir) / 'delayed', True)
    delayed.start.append('--delay-record')
    results = grade(delayed, Path(workdir) / 'delayed-evidence')
    check(all(cell['status'] == 'pass' for cell in results.values()),
          'record: a serving write delayed by one second passes', results)
    (destination / 'record-delayed.json').write_text(json.dumps(results, indent=2) + '\n')
    print('PASS record: serving write delayed by one second', flush=True)

    never = reference_profile(binary, cli, Path(workdir) / 'never', True)
    never.start.append('--never-serving-record')
    never.directory = None
    never.fail_start = None
    results = grade(never, Path(workdir) / 'never-evidence')
    cell = results['record']
    went_red = cell['status'] == 'fail' and 'record: reaches serving' in cell['reason'] and 'starting' in cell['reason']
    check(went_red and all(result['status'] != 'fail' for name, result in results.items() if name != 'record'),
          'record: never publishing serving fails its own assertion', results)
    (destination / 'record-never-serving.red.json').write_text(json.dumps(
        {'class': 'record', 'went_red': went_red, 'results': results}, indent=2) + '\n')
    print('PASS red record: never publishes serving; record cell times out with state starting', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--cli', required=True)
    parser.add_argument('--workdir', required=True)
    parser.add_argument('--prove-red', action='store_true')
    parser.add_argument('--log-dir')
    args = parser.parse_args()
    failures = 0
    for parts, surface_stop in ((False, False), (True, False), (True, True)):
        name = 'parts-surface-stop' if surface_stop else 'parts' if parts else 'App'
        profile = reference_profile(Path(args.binary).resolve(), Path(args.cli).resolve(), Path(args.workdir) / name, parts, surface_stop)
        results = grade(profile, Path(args.workdir) / (name + '-evidence'))
        if surface_stop:
            check(results['standard_ops'].get('host_survived_wire_stop') is True,
                  'reference parts host survives stopping only its surface', results)
        for cell, result in results.items():
            print(f"{result['status'].upper()} {name} {cell}: {result['reason']}", flush=True)
            failures += result['status'] == 'fail'
    if args.prove_red:
        failures += prove_red(Path(args.binary).resolve(), Path(args.cli).resolve(), Path(args.workdir) / 'red', args.log_dir)
        prove_record_readiness(Path(args.binary).resolve(), Path(args.cli).resolve(), Path(args.workdir) / 'readiness', args.log_dir)
    return bool(failures)


if __name__ == '__main__':
    sys.exit(main())
