#!/usr/bin/env python3
"""D5 black-box gates. Owns an isolated reference host; writes JSON evidence.

Run on build1: python3 conformance/thin_receipts.py --out DIR [--gate N]
Performance is opt-in (--gate 4); --seconds 620 proves ten real minutes.
Scratch hosts/data stay outside the artifact directory.
"""
import argparse
import copy
import hashlib
import json
import os
import socket as sockets
import tempfile
import time
from types import SimpleNamespace
from wire_suite import (Wire, Stream, Host, CardoProfile, PROBE, Ingest,
                        check, wait_for, up, SeatHost, SEATS_DOC, _minutes, _seats, Red, ATTRIBUTION)


def authored(event):
    doc = event['document']
    value = doc['authored']
    value = value.get('Ok', value)
    check(doc.get('extent') == 'changed' and 'nodes' not in value,
          'D5 Changed extent omits the full nodes key', {'extent': doc.get('extent'), 'keys': list(value)})
    return value['changed']


def inspect(wire, doc):
    return {n['id']: n for n in wire.ok('document.inspect', {'document_id': doc})['result']['nodes']}


class Oracle:
    def __init__(self, wire, socket, doc, query=False):
        self.wire, self.doc = wire, doc
        self.nodes = inspect(wire, doc)
        self.events = Stream(socket, {'documents': [doc], 'kinds': ['receipt']})
        self.count = 0
        self.query = Stream(socket, {'document_id': doc}, op='query.subscribe') if query else None
        self.rows = {r['id']: r for r in self.query.response['result']['rows']} if query else {}
        self.diffs = 0
        self.steps = []

    def advance(self, label, compare=True):
        events = wait_for(lambda: self.events.of('receipt')[self.count:] or None, 15, 'receipt arrives')
        for _, event in events:
            changed = authored(event)
            detail = event['detail']
            ids = [n['id'] for n in changed]
            expected = sorted((set(detail['created']) | set(detail['touched'])) -
                              (set(detail['deleted']) - set(detail['created'])))
            # Surviving ids, including replace's deleted + created overlap.
            check(ids == sorted(ids) and len(ids) == len(set(ids)), 'changed ids are sorted and unique', ids)
            for node_id in detail['deleted']:
                self.nodes.pop(node_id, None)
            self.nodes.update({n['id']: n for n in changed})
            check(ids == [i for i in expected if i in self.nodes], 'exact created/touched post-state', ids)
            self.count += 1
            self.steps.append({'step': label, 'revision': detail['revision_after'],
                               'changed': ids, 'deleted': detail['deleted']})
        if compare:
            check(self.nodes == inspect(self.wire, self.doc), 'delta equals document.inspect after ' + label)
        if self.query:
            full = self.wire.ok('document.query', {'document_id': self.doc, 'limit': 1000})['result']['rows']
            expected_rows = {r['id']: r for r in full}
            if self.rows != expected_rows:
                wait_for(lambda: len(self.query.diffs()) > self.diffs, 10, 'query diff arrives')
            for diff in self.query.diffs()[self.diffs:]:
                for node_id in diff.get('remove', []):
                    self.rows.pop(node_id, None)
                self.rows.update({r['id']: r for r in diff.get('upsert', [])})
            self.diffs = len(self.query.diffs())
            check(self.rows == expected_rows, 'incremental query equals full re-filter after ' + label)
        return events[-1][1]


def setup(root, binary):
    socket = os.path.join(root, 'host.sock')
    host = Host([binary, 'serve', '--socket', socket], os.path.join(root, 'host.log'))
    wire = Wire(socket)
    return host, wire, socket


def open_doc(wire, doc):
    return wire.ok('document.open', {'document_id': doc, 'durability': {'mode': 'explicit_save'}})['result']


def write(wire, doc, edits):
    head = wire.ok('document.inspect', {'document_id': doc})['result']
    return wire.ok('nonvisual.apply_batch', {'target': {'fence': {'kind': 'whole_document',
        'document_id': doc, 'session': head['session'], 'revision': head['revision']}}, 'edits': edits})


def gate_size(wire, socket, root, args):
    doc = 'size'
    open_doc(wire, doc)
    write(wire, doc, [{'kind': 'nonvisual.put', 'id': f'n-{i:04}', 'family': 'metric',
                      'value': {'padding': 'x' * 700, 'n': 0}} for i in range(4000)])
    oracle = Oracle(wire, socket, doc)
    write(wire, doc, [{'kind': 'nonvisual.put', 'id': 'n-0000', 'family': 'metric', 'value': 1}])
    event = wait_for(lambda: oracle.events.of('receipt'), 15, 'one-node receipt arrives')[-1][1]
    size = len((json.dumps({'event': event}, separators=(',', ':')) + '\n').encode())
    result = {'receipt_bytes': size, 'nodes': len(inspect(wire, doc))}
    oracle.events.wire.sock.shutdown(sockets.SHUT_RDWR)
    oracle.events.close()
    # Persist baseline size even if the gate fails.
    args.evidence.update(result)
    check(size < 8192, 'one-node receipt is under 8 KiB', result)
    check([n['id'] for n in authored(event)] == ['n-0000'], 'changed contains exactly one touched node')
    return result


def gate_delta(wire, socket, root, args):
    probe = copy.deepcopy(PROBE)
    probe['node_types'][0]['payload']['fields']['ref'] = {
        'kind': 'reference', 'targets': {'types': ['wiresuite.item']}, 'on_delete': 'clear'}
    wire.ok('registry.enable', probe)
    doc = 'delta'
    open_doc(wire, doc)
    oracle = Oracle(wire, socket, doc, query=args.gate == 3)
    def verb(label, op, **kw):
        head = wire.ok('document.inspect', {'document_id': doc})['result']
        wire.ok(op, dict(kw, target={'fence': {'kind': 'whole_document', 'document_id': doc,
                    'session': head['session'], 'revision': head['revision']}}))
        oracle.advance(label)
    verb('create', 'node.set', id='p', type='wiresuite.item', payload={'label': 'p'})
    verb('create child', 'node.set', id='c', type='wiresuite.item', payload={'label': 'c'})
    verb('reference', 'node.set', id='r', type='wiresuite.item', payload={'label': 'r', 'ref': 'p'})
    verb('touch', 'node.patch', id='p', set={'label': 'new'})
    verb('link/order', 'node.link', id='c', hierarchy='wiresuite.cascade', parent='p', order='a')
    verb('cascade/reference clear', 'node.remove', id='p')
    check('c' not in oracle.nodes and 'ref' not in oracle.nodes['r']['payload'], 'cascade and reference clear occurred')
    write(wire, doc, [{'kind': 'nonvisual.remove', 'id': 'r'},
                     {'kind': 'nonvisual.create', 'id': 'r', 'type': 'wiresuite.item', 'payload': {'label': 'replacement'}}])
    event = oracle.advance('replace')
    check('r' in event['detail']['deleted'] and 'r' in event['detail']['created'], 'replace deletes and creates same id')
    verb('undo', 'document.undo')
    verb('redo', 'document.redo')
    result = {'steps': oracle.steps, 'query_diffs': oracle.diffs}
    result['ingest_expiry'] = expiry_sequence(root, args)
    return result


def expiry_sequence(root, args):
    work = os.path.join(root, 'seats')
    os.makedirs(work)
    socket = os.path.join(work, 'host.sock')
    run = SimpleNamespace(p=CardoProfile(work), break_mode=None)
    seats = SeatHost(run, work, socket, clock=os.path.join(work, 'clock'))
    seats.binary = args.binary
    seats.seats = lambda *commands: _seats(args.binary, seats.ledger, *commands)
    try:
        seats.set_clock(0)
        seats.seats('put', 'expires', 'live', _minutes(30))
        seats.seats('put', 'survives', 'live')
        seats.start()
        seats.open()
        oracle = Oracle(seats.wire, socket, SEATS_DOC, query=args.gate == 3)
        seats.attach()
        seats.quiet('bootstrap seats')
        oracle.advance('ingest bootstrap')
        expired = next(n['id'] for n in oracle.nodes.values()
                       if n['type'] == 'proofseat.seat' and n['payload']['seat'] == 'expires')
        seats.set_clock(45)
        seats.seats('put', 'survives', 'idle')
        seats.wire.ok('ingest.wake', {'document_id': SEATS_DOC, 'binding': 'seats'})
        seats.quiet('expiry commit settles')
        oracle.advance('ingest live_until removes node')
        check(expired not in oracle.nodes and any(expired in s['deleted'] for s in oracle.steps),
              'live_until expiry appears in receipt.deleted')
        return oracle.steps
    finally:
        seats.stop()


def gate_reset(wire, socket, root, args):
    run = SimpleNamespace(wire=wire, socket_path=socket, path=lambda name: os.path.join(root, name))
    ing = Ingest(run)
    doc = ing.doc('d5-reset')
    path = ing.file('source', up('a', 1))
    oracle = Oracle(wire, socket, doc)
    cursor = None
    states = []
    def consume(label):
        nonlocal cursor
        oracle.advance(label)
        for step in oracle.steps[len(states):]:
            if 'ingest-cursor:wrkp' in step['deleted']:
                cursor = None
            event = oracle.events.of('receipt')[len(states)][1]
            for node in authored(event):
                if node['id'] == 'ingest-cursor:wrkp':
                    cursor = node
            states.append(cursor is None)
        check(cursor == inspect(wire, doc).get('ingest-cursor:wrkp'), 'cached cursor matches inspection after ' + label)
    ing.attach(doc, 'wrkp', path, pause_ms=300)
    ing.quiet(doc, 'wrkp')
    consume('bootstrap')
    ing.append(path, up('a', 2))
    ing.wake(doc, 'wrkp')
    ing.quiet(doc, 'wrkp')
    consume('live')
    check(states[-1] is False, 'live is not bootstrapping')
    # A truncated provider cursor causes reset; the next bootstrap is nonempty.
    with open(path, 'w') as handle:
        handle.write(json.dumps(up('b', 3)) + '\n')
    ing.wake(doc, 'wrkp')
    wait_for(lambda: len(oracle.events.of('receipt')) > oracle.count, 15, 'provider reset receipt arrives')
    consume('reset')
    ing.quiet(doc, 'wrkp')
    consume('rebuild')
    check(any(states[i:i+3] == [False, True, False] for i in range(len(states)-2)),
          'cursor bootstrapping transitions false -> true -> false', states)
    check('b' in ing.facts(doc), 'reset rebuild is nonempty')
    return {'bootstrapping': states, 'steps': oracle.steps}


def gate_perf(wire, socket, root, args):
    # Same real wire attribution and perf.snapshot subtraction as the parent
    # task's attrib.py/perfdiff.py, with the isolated reference socket.
    gate_size_setup = SimpleNamespace(evidence={})
    try:
        gate_size(wire, socket, root, gate_size_setup)
    except Red:
        if not gate_size_setup.evidence.get('receipt_bytes'):
            raise
        # The size gate is separately recorded; measure the full baseline too.
    stream = Stream(socket, {'documents': ['size']})
    start_cursor = stream.response['result']['cursor']
    head = wire.ok('document.inspect', {'document_id': 'size'})['result']
    perf_a = wire.ok('perf.snapshot')['result']
    started = time.monotonic()
    count = 0
    while time.monotonic() - started < args.seconds:
        wire.ok('nonvisual.apply_batch', {'target': {'fence': {'kind': 'whole_document',
            'document_id': 'size', 'session': head['session'], 'revision': head['revision']}},
            'edits': [{'kind': 'nonvisual.put', 'id': 'n-0000', 'family': 'metric', 'value': count}]})
        head['revision'] += 1
        count += 1
        time.sleep(max(0, started + count / args.rate - time.monotonic()))
    elapsed = time.monotonic() - started
    perf_b = wire.ok('perf.snapshot')['result']
    events = stream.of('receipt')
    sizes = [len((json.dumps({'event': e}, separators=(',', ':')) + '\n').encode()) for _, e in events]
    resume = Wire(socket).call('events.subscribe', {'documents': ['size'], 'after': start_cursor,
                              'incarnation': stream.response['result']['host_incarnation']})
    spans, cpu = {}, {}
    for name in ('subscription.deliver', 'owner.readback'):
        delta = perf_b['spans'].get(name, {}).get('total_us', 0) - perf_a['spans'].get(name, {}).get('total_us', 0)
        spans[name] = delta / 1e6 * 60 / elapsed
        a_cpu = perf_a['spans'].get(name, {}).get('cpu_total_us')
        b_cpu = perf_b['spans'].get(name, {}).get('cpu_total_us')
        cpu[name] = (b_cpu - (a_cpu or 0)) / 1e6 * 60 / elapsed if b_cpu is not None else None
    oldest = resume.get('error', {}).get('details', {}).get('oldest', start_cursor)
    retained = [at for at, event in stream.of('receipt') if event['cursor'] >= oldest]
    ring_span = (time.time() * 1000 - retained[0]) / 1000 if retained else 0
    result = {'ring_span_seconds': ring_span, 'seconds': elapsed, 'receipts': len(events), 'receipt_bytes_avg': sum(sizes) / len(sizes),
              'receipt_bytes_per_s': sum(sizes) / elapsed, 'wall_seconds_per_minute': spans, 'cpu_seconds_per_minute': cpu,
              'perf_before': perf_a, 'perf_after': perf_b,
              'resume': resume, 'receipt_rate': len(events) / elapsed}
    args.evidence.update(result)
    check(resume.get('ok') and elapsed >= 600, 'ring retains at least ten minutes at measured rate',
          {'seconds': elapsed, 'ring_span_seconds': ring_span, 'resume': resume})
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default=os.path.abspath('target/debug/cardo-proof'))
    parser.add_argument('--out', required=True)
    parser.add_argument('--pre-caller', action='store_true',
                        help='omit attribution for a pre-T-12531 baseline kernel')
    parser.add_argument('--gate', type=int, choices=range(1, 6), action='append')
    parser.add_argument('--seconds', type=float, default=620)
    parser.add_argument('--rate', type=float, default=1)
    args = parser.parse_args()
    if args.pre_caller:
        ATTRIBUTION.clear()
    os.makedirs(args.out, exist_ok=True)
    failed = False
    for gate in args.gate or [1, 2, 3, 5]:
        args.gate, args.evidence = gate, {'binary': args.binary,
            'binary_sha256': hashlib.sha256(open(args.binary, 'rb').read()).hexdigest(),
            'pre_caller_envelope': args.pre_caller}
        with tempfile.TemporaryDirectory(prefix='cardo-d5-') as root:
            host, wire, socket = setup(root, args.binary)
            try:
                args.evidence.update({1: gate_size, 2: gate_delta, 3: gate_delta,
                                      4: gate_perf, 5: gate_reset}[gate](wire, socket, root, args))
                args.evidence['passed'] = True
            except Exception as error:
                args.evidence.update(passed=False, error=str(error))
                failed = True
            finally:
                host.kill()
        with open(os.path.join(args.out, f'gate-{gate}.json'), 'w') as handle:
            json.dump(args.evidence, handle, indent=2)
        print(json.dumps({'gate': gate, **{k: v for k, v in args.evidence.items() if not k.startswith('perf_')}}), flush=True)
    raise SystemExit(int(failed))


if __name__ == '__main__':
    main()
