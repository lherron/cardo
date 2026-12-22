from pathlib import Path
import json
import subprocess
import tempfile
import threading
import time

from program_process import Host, eventually
from program_wire import (
    Proxy,
    Raw,
    close_wire_host,
    host_requests,
    records,
    same_rows,
    seen,
    wire_host,
)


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
    h = wire_host(suite, 'multi', deadline=2500, proxy={}, wait_timeout=1.0)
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


def g7_replay_leg(suite):
    h, ledger, seqs = follow_start(suite)
    try:
        g7_replay(suite, h, ledger, seqs)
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
        g7_replay_leg(suite)
        g7_restart(suite, False)
        g7_lag(suite)
        return
    claim = 'G7 leg 3 no reset'
    try:
        g7_restart(suite, True)
    except AssertionError as error:
        assert str(error).startswith(claim), f'G7 lag_resume failed during setup, not {claim}: {error}'
        raise AssertionError(f'G7 no reset: {error}')
    raise AssertionError(f'G7 lag_resume did not break {claim}')


def g2_watch(suite, broken):
    # Program.alive() throttles heartbeats to 1 s; a 2.5 s deadline keeps 1.5 s
    # of scheduler margin under load while still tripping within the 5.5 s hold.
    h = wire_host(suite, 'idle', deadline=2500, untick=broken)
    try:
        first = eventually(lambda: seen(h, 'change'), 10)
        assert first and first[0]['change']['reset'], 'G2-watch setup: the program watches'
        pid = first[0]['pid']
        time.sleep(5.5)
        status = h.status()
        assert status['state'] == 'running' and status['restarts'] == 0 and status['pid'] == pid, \
            f'G2-watch a program idle on a quiet watch is not restarted: {status}'
    finally:
        close_wire_host(h)


def g2_call(suite, broken):
    h = wire_host(suite, 'held', deadline=2500, proxy={'hold': True}, timeout=5.5, untick=broken)
    try:
        calling = eventually(lambda: seen(h, 'calling'), 10)
        assert calling, 'G2-call setup: the program made its call'
        pid = calling[0]['pid']
        held = eventually(lambda: seen(h, 'held'), 10)
        status = h.status()
        assert held and held[0] == dict(held[0], pid=pid, held='CallTimeout') and status['restarts'] == 0 \
            and status['pid'] == pid, \
            f'G2-call a program waiting on a call held past the deadline is not restarted: {status} {held}'
    finally:
        close_wire_host(h)


def call_host(suite, mode='watch', deadline=2500):
    return Host(suite, mode, deadline=deadline, program='call_program', wait_operations=True, setup=lambda h: {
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
        assert eventually(lambda: seen(h, 'served')), 'G6 silence program entered hang loop'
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
