#!/usr/bin/env python3
r"""A5 performance budget for cardo on HRC's stage-1 kernel (T-11426).

Measured, never gated (docs/explorations/pre-hrc-cardo-gaps.md §3, A5). Runs
only against an isolated HRC dev env built over a sanitized store copy
(prepare-a5-copy.py, then `scripts/dev-env.sh up` in hrc-runtime); it refuses
any root outside /tmp or ~/praesidium/var/scratch/cardo/T-11449. The dev daemon
must already be up. This driver owns the dev kernel process: it starts it,
restarts it for rebuilds and SIGSTOPs/SIGCONTs it for forced catch-up.

Every write goes to the copy: benchmark rows (prefix `a5`) seeded into its
sessions/runtimes tables, retitles through the dev daemon's API (the real
append path, so the kernel's bounded-stream wake fires), and a re-sequenced
replay of the copy's own hrc_events for catch-up.

Environment (hrc-runtime T-11442's recipe), then the bench:

    python3 ~/praesidium/var/wrkq-artifacts/T-11442/prepare-a5-copy.py \
        --source-db ~/praesidium/var/state/hrc/state.sqlite --root /tmp/hrc-a5-T-11426
    # in a clean terminal (the daemon refuses an agent-harness shell):
    cd ~/praesidium/hrc-runtime && HRC_DEV_ENV_ROOT=/tmp/hrc-a5-T-11426 bash scripts/dev-env.sh up
    python3 bench/hrc_a5.py --root /tmp/hrc-a5-T-11426 --out DIR     # or: just bench-hrc-a5 DIR
    HRC_DEV_ENV_ROOT=/tmp/hrc-a5-T-11426 bash scripts/dev-env.sh down   # removes the root
"""
import argparse
import http.client
import json
import os
import pathlib
import platform
import resource
import selectors
import signal
import socket
import sqlite3
import statistics
import subprocess
import threading
import time
import urllib.parse
from datetime import datetime, timezone

LIVE_SEATS, LIVE_RUNTIMES, LIVE_PROJECTS = 92, 18, 17  # live M1 probe, 2026-10-20 (T-11442)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]


def summary(xs, scale=1):
    xs = [x * scale for x in xs]
    if not xs:
        return dict(n=0)
    return dict(n=len(xs), min=round(min(xs), 2), p50=round(pct(xs, 50), 2), p95=round(pct(xs, 95), 2),
                p99=round(pct(xs, 99), 2), max=round(max(xs), 2), mean=round(statistics.fmean(xs), 2))


def summary_ms(seconds):
    return summary(seconds, 1000)


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout=30):
        super().__init__('localhost', timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


class Hrc:
    def __init__(self, sock):
        self.sock = sock
        self.local = threading.local()

    def conn(self):
        if getattr(self.local, 'c', None) is None:
            self.local.c = UnixHTTP(self.sock)
        return self.local.c

    def request(self, method, route, query=None, body=None):
        url = route + ('?' + urllib.parse.urlencode(query) if query else '')
        data = None if body is None else json.dumps(body).encode()
        for attempt in range(2):
            c = self.conn()
            try:
                c.request(method, url, body=data, headers={'content-type': 'application/json'} if data else {})
                r = c.getresponse()
                payload = r.read()
                if r.status >= 300:
                    raise RuntimeError(f'{method} {route}: {r.status} {payload[:300]!r}')
                return json.loads(payload)
            except (http.client.HTTPException, OSError):
                c.close()
                self.local.c = None
                if attempt:
                    raise

    def get(self, route, query=None):
        return self.request('GET', route, query)


class Wire:
    """Newline-JSON wire client with its own receive buffer, so a subscriber
    can hand the bytes after its reply to a selector loop."""

    def __init__(self, path, timeout=60):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(timeout)
        self.sock.connect(str(path))
        self.buf = b''
        self.n = 0

    def send(self, op, args=None):
        self.n += 1
        self.sock.sendall((json.dumps(dict(id=f'{op}-{self.n}', op=op, args=args or {})) + '\n').encode())

    def readline(self):
        while b'\n' not in self.buf:
            chunk = self.sock.recv(1 << 20)
            if not chunk:
                raise ConnectionError('wire closed')
            self.buf += chunk
        line, self.buf = self.buf.split(b'\n', 1)
        return line

    def call(self, op, args=None):
        self.send(op, args)
        result = json.loads(self.readline())
        assert result.get('ok'), result
        return result['result']

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class Kernel:
    """The dev kernel, owned by this driver."""

    def __init__(self, binary, run_dir, log_dir):
        self.binary, self.run_dir, self.log_dir = binary, run_dir, log_dir
        self.proc = None
        self.starts = 0

    def start(self):
        self.starts += 1
        env = dict(os.environ, HRC_RUNTIME_DIR=str(self.run_dir),
                   HRC_STATE_DIR=str(self.run_dir.parent / 'state'))
        log = open(self.log_dir / f'kernel-{self.starts}.stderr.log', 'w')
        t0 = time.monotonic()
        self.proc = subprocess.Popen([self.binary, '--runtime-root', str(self.run_dir),
                                      '--ledger-path', str(self.run_dir.parent / 'state/state.sqlite'),
                                      '--hrc-socket', str(self.run_dir / 'hrc.sock')], env=env,
                                     stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=log, text=True)
        ready = json.loads(self.proc.stdout.readline())
        serving = time.monotonic() - t0
        assert ready['status'] == 'serving' and ready['pid'] == self.proc.pid, ready
        self.socket = ready['socket']
        return t0, serving

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def rss_cpu(self):
        out = subprocess.run(['ps', '-o', 'rss=,%cpu=,time=', '-p', str(self.proc.pid)],
                             capture_output=True, text=True).stdout.split()
        return dict(rss_mb=round(int(out[0]) / 1024, 1), cpu_pct=float(out[1]), cpu_time=out[2]) if out else None


def machine_state():
    ps = subprocess.run(['ps', '-A', '-o', '%cpu=,comm='], capture_output=True, text=True).stdout.splitlines()
    procs = []
    for line in ps:
        parts = line.strip().split(None, 1)
        if len(parts) == 2:
            procs.append((float(parts[0]), parts[1].rsplit('/', 1)[-1]))
    procs.sort(reverse=True)
    return dict(at=now_iso(), loadavg=[round(x, 2) for x in os.getloadavg()],
                cpu_pct_sum=round(sum(p[0] for p in procs), 1),
                top_cpu=[dict(cpu=c, comm=n) for c, n in procs[:6]],
                vm_pressure=subprocess.run(['memory_pressure', '-Q'], capture_output=True, text=True).stdout.strip())


def machine_info():
    def sysctl(k):
        return subprocess.run(['sysctl', '-n', k], capture_output=True, text=True).stdout.strip()
    return dict(host=platform.node(), model=sysctl('hw.model'), cpu=sysctl('machdep.cpu.brand_string'),
                ncpu=int(sysctl('hw.ncpu')), perf_cores=sysctl('hw.perflevel0.physicalcpu'),
                mem_gb=round(int(sysctl('hw.memsize')) / 2**30), os=platform.platform(),
                python=platform.python_version())


# ---------------------------------------------------------------- seeding

def seed(db_path, start, count, runtimes, projects):
    """Benchmark-owned sessions (and runtimes for the first `runtimes`), all
    `a5`-prefixed so they are identifiable in the copy."""
    db = sqlite3.connect(db_path, timeout=60)
    ts = now_iso()
    hs = []
    for i in range(start, start + count):
        hsid = f'hsid-a5-{i:05d}'
        scope = f'agent:a5a{i % 37}:project:a5p{i % projects}:task:a5t{i:05d}'
        db.execute('INSERT INTO sessions(host_session_id, scope_ref, lane_ref, generation, status, created_at, updated_at) '
                   "VALUES (?, ?, 'main', 1, 'active', ?, ?)", (hsid, scope, ts, ts))
        db.execute('INSERT INTO continuities(scope_ref, lane_ref, active_host_session_id, updated_at, scope_kind, '
                   "agent_id, project_id, task_id) VALUES (?, 'main', ?, ?, 'project-task', ?, ?, ?)",
                   (scope, hsid, ts, f'a5a{i % 37}', f'a5p{i % projects}', f'a5t{i:05d}'))
        if i - start < runtimes:
            state = dict(contextReading=dict(turnId=f'turn-a5-{i}', usedTokens=1000 + i, windowTokens=1000000,
                                             observedAt=ts, model=dict(id='claude-opus-5-5', source='provider-response')))
            db.execute('INSERT INTO runtimes(runtime_id, host_session_id, scope_ref, lane_ref, generation, transport, '
                       'harness, provider, status, supports_inflight_input, last_activity_at, created_at, updated_at, '
                       "runtime_state_json) VALUES (?, ?, ?, 'main', 1, 'headless', 'a5-bench', 'anthropic', ?, 0, ?, ?, ?, ?)",
                       (f'rt-a5-{i:05d}', hsid, scope, 'busy' if i % 3 == 0 else 'ready', ts, ts, ts, json.dumps(state)))
            hs.append(hsid)
    db.commit()
    db.close()
    return hs


def clear_seed(db_path):
    """Drop an earlier run's benchmark rows so a rerun starts at the same shape."""
    db = sqlite3.connect(db_path, timeout=60)
    db.execute("DELETE FROM runtimes WHERE runtime_id LIKE 'rt-a5-%'")
    db.execute("DELETE FROM session_metadata WHERE scope_ref LIKE 'agent:a5a%'")
    db.execute("DELETE FROM continuities WHERE scope_ref LIKE 'agent:a5a%'")
    db.execute("DELETE FROM session_index WHERE scope_ref LIKE 'agent:a5a%'")
    db.execute("DELETE FROM sessions WHERE host_session_id LIKE 'hsid-a5-%'")
    db.commit()
    db.close()


def seed_titles(hrc, hsids):
    for h in hsids:
        hrc.request('PATCH', '/v1/sessions/metadata',
                    body=dict(scopeRef=hrc.get(f'/v1/sessions/by-host/{h}')['scopeRef'],
                              laneRef='main', set=dict(title='a5-0')))


# ---------------------------------------------------------------- kernel reads

def seat_query(wire, **extra):
    return wire.call('document.query', dict(document_id='hrc', type='hrc.seat', limit=5000, **extra))


def counts(wire):
    out = {}
    for t in ['hrc.seat', 'hrc.runtime', 'hrc.project']:
        out[t] = len(wire.call('document.query', dict(document_id='hrc', type=t, limit=5000))['rows'])
    return out


def ingest_binding(wire):
    return wire.call('ingest.status', dict(document_id='hrc'))['bindings'][0]


def wait_bootstrapped(wire, deadline=300):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        q = seat_query(wire, fields=['sessionRef'])
        b = ingest_binding(wire)
        if q['rows'] and not q['bootstrapping'] and b['caught_up']:
            return q, b
        time.sleep(0.02)
    raise AssertionError(('bootstrap timeout', ingest_binding(wire)))


def rebuild(kernel, reps):
    """Cold start to a bootstrapped, caught-up projection."""
    out = []
    for _ in range(reps):
        kernel.stop()
        t0, serving = kernel.start()
        wire = Wire(kernel.socket)
        _, b = wait_bootstrapped(wire)
        total = time.monotonic() - t0
        out.append(dict(serving_s=round(serving, 3), bootstrapped_s=round(total, 3), runs=b['runs'],
                        cursor=b['cursor'], kernel=kernel.rss_cpu()))
        wire.close()
    return dict(reps=out, bootstrapped_s=summary_ms([r['bootstrapped_s'] for r in out]))


def hrc_read_set(hrc, reps=5):
    """What the projector pays HRC per state() read (attribution, not cardo)."""
    since = datetime.fromtimestamp(time.time() - 86400, timezone.utc).isoformat()
    routes = {
        'sessions_24h': ('/v1/sessions', dict(updatedSince=since, latestGeneration='true')),
        'presentation_runtimes': ('/v1/presentation/runtimes', None),
        'latest_by_session': ('/v1/events/latest-by-session', None),
        'events_page_1000': ('/v1/events/page', dict(afterSeq=0, limit=1000)),
    }
    out = {}
    for name, (route, q) in routes.items():
        ts, size = [], None
        for _ in range(reps):
            t = time.monotonic()
            v = hrc.get(route, q)
            ts.append(time.monotonic() - t)
            size = len(v) if isinstance(v, list) else len(v.get('runtimes', v.get('rows', [])))
        out[name] = dict(items=size, **summary_ms(ts))
    return out


def query_fanout(sock, levels, seconds):
    out = {}
    shapes = {
        'seats_full': dict(document_id='hrc', type='hrc.seat', limit=5000),
        'whole_doc': dict(document_id='hrc', limit=5000),
        'one_seat_where': None,
    }
    probe = Wire(sock)
    one = seat_query(probe, fields=['sessionRef'])['rows'][0]['payload']['sessionRef']
    probe.close()
    shapes['one_seat_where'] = dict(document_id='hrc', type='hrc.seat', where={'sessionRef': one})
    for shape, args in shapes.items():
        for c in levels:
            lat, lock, stop = [], threading.Lock(), time.monotonic() + seconds
            rows = [0]

            def worker():
                w = Wire(sock)
                mine = []
                while time.monotonic() < stop:
                    t = time.monotonic()
                    r = w.call('document.query', args)
                    mine.append(time.monotonic() - t)
                    rows[0] = len(r['rows'])
                w.close()
                with lock:
                    lat.extend(mine)
            threads = [threading.Thread(target=worker) for _ in range(c)]
            t0 = time.monotonic()
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            elapsed = time.monotonic() - t0
            out[f'{shape}/c{c}'] = dict(concurrency=c, rows=rows[0], queries=len(lat),
                                        qps=round(len(lat) / elapsed, 1), latency_ms=summary_ms(lat))
    return out


class Fanout:
    """N subscriber connections read by one selector thread."""

    def __init__(self, sock, n, op, args):
        self.sel = selectors.DefaultSelector()
        self.subs = []
        self.lock = threading.Lock()
        self.arrivals = []  # (sub index, monotonic, parsed line)
        self.lags = 0
        t0 = time.monotonic()
        for i in range(n):
            w = Wire(sock)
            w.call(op, args)
            w.sock.setblocking(False)
            self.subs.append([w, w.buf])
            self.sel.register(w.sock, selectors.EVENT_READ, i)
        self.subscribe_s = time.monotonic() - t0
        self.running = True
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def loop(self):
        while self.running:
            for key, _ in self.sel.select(timeout=0.2):
                i = key.data
                w, buf = self.subs[i]
                try:
                    chunk = w.sock.recv(1 << 20)
                except BlockingIOError:
                    continue
                if not chunk:
                    self.sel.unregister(w.sock)
                    continue
                buf += chunk
                at = time.monotonic()
                *lines, buf = buf.split(b'\n')
                self.subs[i][1] = buf
                for line in lines:
                    v = json.loads(line)
                    if v.get('event', {}).get('kind') == 'lag':
                        self.lags += 1
                    with self.lock:
                        self.arrivals.append((i, at, v))

    def close(self):
        self.running = False
        self.thread.join()
        for w, _ in self.subs:
            w.close()


def titles_in(v):
    """(hostSessionId, title counter) for every seat row a diff upserts."""
    d = v.get('diff')
    if not d:
        return []
    out = []
    for row in d.get('upsert', []) + d.get('rows', []):
        t = row['payload'].get('title', '')
        if t.startswith('a5-'):
            out.append((row['payload']['hostSessionId'], int(t[3:])))
    return out


class Committer:
    """Retitles through the dev daemon at a fixed rate; each retitle appends
    one hrc_events row (session.metadata.changed) and wakes the kernel's stream."""

    def __init__(self, hrc, hsids):
        self.hrc, self.hsids = hrc, hsids
        self.scopes = {h: hrc.get(f'/v1/sessions/by-host/{h}')['scopeRef'] for h in hsids}
        self.k = 1_000_000 * int(time.time() % 1000)  # strictly above earlier runs' counters
        self.sent = []  # (hsid, k, monotonic)

    def run(self, rate, seconds, workers=4):
        total = int(rate * seconds)
        t0 = time.monotonic()
        jobs, lock = list(range(total)), threading.Lock()
        post_lat, late = [], [0]

        def worker():
            while True:
                with lock:
                    if not jobs:
                        return
                    j = jobs.pop(0)
                    self.k += 1
                    k = self.k
                due = t0 + j / rate
                d = due - time.monotonic()
                if d > 0:
                    time.sleep(d)
                elif d < -0.05:
                    late[0] += 1
                h = self.hsids[j % len(self.hsids)]
                s = time.monotonic()
                with lock:
                    self.sent.append((h, k, s))
                self.hrc.request('PATCH', '/v1/sessions/metadata',
                                 body=dict(scopeRef=self.scopes[h],
                                           laneRef='main', set=dict(title=f'a5-{k}')))
                post_lat.append(time.monotonic() - s)
        threads = [threading.Thread(target=worker) for _ in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return dict(target_rate=rate, sent=total, wall_s=round(time.monotonic() - t0, 3),
                    achieved_rate=round(total / (time.monotonic() - t0), 1), late_over_50ms=late[0],
                    hrc_post_ms=summary_ms(post_lat))


def deliveries(fan, sent, sub_count, wait_s=30):
    """Per (subscriber, retitle): first diff showing that title or a later one
    for the same session. Coalesced retitles count as delivered by the later diff."""
    end = time.monotonic() + wait_s
    pending = {}
    for h, k, s in sent:
        pending.setdefault(h, []).append((k, s))
    while True:
        with fan.lock:
            arrivals = list(fan.arrivals)
        best = {}  # (sub, hsid) -> list of (at, k) in arrival order
        for i, at, v in arrivals:
            for h, k in titles_in(v):
                best.setdefault((i, h), []).append((at, k))
        lat, missing = [], 0
        for h, items in pending.items():
            for i in range(sub_count):
                seen = best.get((i, h), [])
                for k, s in items:
                    hit = next((at for at, kk in seen if kk >= k and at >= s), None)
                    if hit is None:
                        missing += 1
                    else:
                        lat.append(hit - s)
        if missing == 0 or time.monotonic() > end:
            return lat, missing
        time.sleep(0.25)


def receipts(fan_events, since):
    with fan_events.lock:
        lines = [(at, v) for _, at, v in fan_events.arrivals if at >= since]
    return [v for _, v in lines if v.get('event', {}).get('kind') == 'receipt']


class RunSampler:
    """Polls ingest.status and keeps every distinct settled run: how long one
    ingest pass (ledger page + projector state reads + commit) takes."""

    def __init__(self, sock):
        self.wire = Wire(sock)
        self.runs = {}
        self.running = True
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def loop(self):
        while self.running:
            r = ingest_binding(self.wire).get('last_run') or {}
            if r.get('settled_at_ms'):
                self.runs[(r['started_at_ms'], r['settled_at_ms'])] = r
            time.sleep(0.03)

    def close(self):
        self.running = False
        self.thread.join()
        self.wire.close()
        runs = list(self.runs.values())
        return dict(sampled=len(runs),
                    duration_ms=summary([r['settled_at_ms'] - r['started_at_ms'] for r in runs]),
                    edits=summary([r.get('edits', 0) for r in runs]),
                    results=sorted({r.get('result') for r in runs} - {None}))


def commit_leg(kernel, hrc, hsids, rate, seconds):
    wire = Wire(kernel.socket)
    b0 = ingest_binding(wire)
    seats = Fanout(kernel.socket, 1, 'query.subscribe', dict(document_id='hrc', type='hrc.seat'))
    events = Fanout(kernel.socket, 1, 'events.subscribe', dict(documents=['hrc'], kinds=['receipt']))
    c = Committer(hrc, hsids)
    sampler = RunSampler(kernel.socket)
    t0 = time.monotonic()
    sent = c.run(rate, seconds, workers=max(4, rate // 3))
    lat, missing = deliveries(seats, c.sent, 1)
    runs = sampler.close()
    elapsed = time.monotonic() - t0
    rec = receipts(events, t0)
    b1 = ingest_binding(wire)
    seats.close()
    events.close()
    wire.close()
    return dict(**sent, commit_to_subscriber_ms=summary_ms(lat), undelivered=missing,
                kernel_receipts=len(rec), receipts_per_s=round(len(rec) / elapsed, 2),
                retitles_per_receipt=round(len(c.sent) / max(1, len(rec)), 2),
                ingest_runs_settled=b1['runs']['settled'] - b0['runs']['settled'], ingest_run=runs,
                ingest_errors=b1['last_error'], lags=seats.lags + events.lags, kernel=kernel.rss_cpu())


def subscribe_fanout(kernel, hrc, hsids, levels, commits=20, rate=2):
    out = {}
    for n in levels:
        seats = Fanout(kernel.socket, n, 'query.subscribe', dict(document_id='hrc', type='hrc.seat'))
        events = Fanout(kernel.socket, n, 'events.subscribe', dict(documents=['hrc'], kinds=['receipt']))
        c = Committer(hrc, hsids)
        t0 = time.monotonic()
        c.run(rate, commits / rate, workers=1)
        lat, missing = deliveries(seats, c.sent, n)
        rec = receipts(events, t0)
        per_sub = {}
        for v in rec:
            key = json.dumps(v, sort_keys=True)
            per_sub[key] = per_sub.get(key, 0) + 1
        out[f'n{n}'] = dict(subscribers=n, query_subscribe_all_s=round(seats.subscribe_s, 3),
                            events_subscribe_all_s=round(events.subscribe_s, 3), retitles=commits,
                            commit_to_each_query_subscriber_ms=summary_ms(lat), undelivered=missing,
                            receipt_lines=len(rec), receipts=len(per_sub),
                            min_subscribers_per_receipt=min(per_sub.values()) if per_sub else None,
                            lags=seats.lags + events.lags, kernel=kernel.rss_cpu())
        seats.close()
        events.close()
    return out


def subscriber_memory(kernel, levels, cycles=1):
    """Kernel RSS against idle subscriber count, per subscription kind, on a
    fresh kernel per kind. Repeat open/close on the same process to distinguish
    allocator high-water from growth on every subscription cycle."""
    out = {}
    for op, args in [('events.subscribe', dict(documents=['hrc'], kinds=['receipt'])),
                     ('query.subscribe', dict(document_id='hrc', type='hrc.seat'))]:
        kernel.stop()
        kernel.start()
        w = Wire(kernel.socket)
        wait_bootstrapped(w)
        w.close()
        time.sleep(1)
        rows = [dict(subscribers=0, rss_mb=kernel.rss_cpu()['rss_mb'])]
        for cycle in range(1, cycles + 1):
            subs = []
            try:
                for n in levels:
                    t = time.monotonic()
                    while len(subs) < n:
                        sub = Wire(kernel.socket)
                        subs.append(sub)
                        sub.call(op, args)
                    took = time.monotonic() - t
                    time.sleep(1)
                    rows.append(dict(cycle=cycle, subscribers=n, rss_mb=kernel.rss_cpu()['rss_mb'],
                                     subscribe_s=round(took, 3)))
            finally:
                for sub in subs:
                    sub.close()
            time.sleep(2)
            rows.append(dict(cycle=cycle, subscribers='closed', rss_mb=kernel.rss_cpu()['rss_mb']))
        first_peak = rows[len(levels)]
        out[op] = dict(rows=rows, cycles=cycles,
                       mb_per_subscriber=round((first_peak['rss_mb'] - rows[0]['rss_mb']) /
                                               first_peak['subscribers'], 2))
    return out


def profile_ingest(kernel, hrc, hsids, out, label, seconds=8):
    """macOS `sample` of the kernel while it ingests retitles at 10/s: where
    an ingest run's time goes (HRC reads, projector, cardo commit)."""
    stacks = out / f'{label}.ingest.sample.txt'
    c = Committer(hrc, hsids)
    t = threading.Thread(target=c.run, args=(10, seconds + 2))
    t.start()
    time.sleep(1)
    subprocess.run(['sample', str(kernel.proc.pid), str(seconds), '-file', str(stacks)], capture_output=True)
    t.join()
    return dict(stacks=str(stacks), seconds=seconds)


def probe_kernel(kernel, out, label):
    """Evidence for a leg that failed on the wire: is the process alive, does
    each request class still answer, and where are its threads."""
    alive = kernel.proc is not None and kernel.proc.poll() is None
    probes = {}
    for op, args in [('resync', {}), ('ingest.status', dict(document_id='hrc')),
                     ('query.subscribe', dict(document_id='hrc', type='hrc.seat'))]:
        try:
            w = Wire(kernel.socket, timeout=10)
            r = w.call(op, args)
            probes[op] = 'ok' if op != 'ingest.status' else dict(ok=True, last_error=r['bindings'][0]['last_error'])
            w.close()
        except Exception as e:  # noqa: BLE001 - recorded as evidence
            probes[op] = repr(e)[:400]
    stacks = None
    if alive:
        stacks = str(out / f'{label}.sample.txt')
        subprocess.run(['sample', str(kernel.proc.pid), '1', '-file', stacks], capture_output=True)
    return dict(alive=alive, exit=None if alive else kernel.proc.returncode, probes=probes, stacks=stacks,
                kernel=kernel.rss_cpu() if alive else None, machine=machine_state())


def scale_legs(kernel, hrc, hsids, a, out, scale):
    wire = Wire(kernel.socket)
    shape = counts(wire)
    wire.close()
    res = dict(nodes=shape, hrc_read_set=hrc_read_set(hrc), machine_before=machine_state(), failures=[])
    legs = [
        ('rebuild', lambda: rebuild(kernel, a.rebuild_reps)),
        ('query_fanout', lambda: query_fanout(kernel.socket, a.query_levels, a.query_seconds)),
        ('subscribe_fanout', lambda: subscribe_fanout(kernel, hrc, hsids, a.subscribe_levels)),
        ('commit_10_per_s_sustained', lambda: commit_leg(kernel, hrc, hsids, 10, a.sustained_seconds)),
        ('commit_50_per_s_burst', lambda: commit_leg(kernel, hrc, hsids, 50, a.burst_seconds)),
        ('subscriber_memory', lambda: subscriber_memory(kernel, a.memory_levels, a.memory_cycles)),
        ('profile_ingest', lambda: profile_ingest(kernel, hrc, hsids, out, f'x{scale}')),
    ]
    for name, leg in legs:
        if a.legs and name not in a.legs:
            continue
        try:
            res[name] = leg()
        except (AssertionError, OSError) as e:
            # A failed leg is a finding, not the end of the run: keep its
            # evidence, start a fresh kernel and measure the remaining legs.
            res[name] = dict(error=repr(e)[:1000], probe=probe_kernel(kernel, out, f'x{scale}-{name}'))
            res['failures'].append(name)
            kernel.stop()
            kernel.start()
            w = Wire(kernel.socket)
            wait_bootstrapped(w)
            w.close()
    res['machine_after'] = machine_state()
    return res


def catch_up(kernel, hrc, db_path, rows_wanted, cap_s):
    """SIGSTOP the caught-up kernel, append a re-sequenced copy of the store's
    own history (same sparse gaps, sessions and payloads), SIGCONT the same pid
    and time the cursored catch-up to the new head."""
    wire = Wire(kernel.socket)
    _, b0 = wait_bootstrapped(wire)
    wire.close()
    db = sqlite3.connect(db_path, timeout=120)
    lo, hi, n = db.execute('SELECT min(hrc_seq), max(hrc_seq), count(*) FROM hrc_events WHERE hrc_seq <= ?',
                           (b0['cursor']['seq'],)).fetchone()
    stream_hi = db.execute('SELECT max(stream_seq) FROM hrc_events').fetchone()[0]
    # Take the newest rows_wanted original rows (by seq) as the template.
    floor = db.execute('SELECT hrc_seq FROM hrc_events WHERE hrc_seq <= ? ORDER BY hrc_seq DESC LIMIT 1 OFFSET ?',
                       (hi, rows_wanted - 1)).fetchone()
    floor = floor[0] if floor else lo
    offset = hi - floor + 1
    cols = ('stream_seq, ts, host_session_id, scope_ref, lane_ref, generation, runtime_id, run_id, launch_id, app_id, '
            'app_session_key, category, event_kind, transport, error_code, replayed, payload_json, evidence_origin')
    pid = kernel.proc.pid
    os.kill(pid, signal.SIGSTOP)
    t_ins = time.monotonic()
    step = 50_000
    try:
        start = floor
        while start <= hi:
            end = start + step * 2
            db.execute(f'INSERT INTO hrc_events(hrc_seq, {cols}) SELECT hrc_seq + ?, stream_seq - ? + ?, '
                       f'{cols.split(", ", 1)[1]} FROM hrc_events WHERE hrc_seq >= ? AND hrc_seq < ? AND hrc_seq <= ?',
                       (offset, 0, stream_hi, start, end, hi))
            db.commit()
            start = end
        appended = db.execute('SELECT count(*), min(hrc_seq), max(hrc_seq) FROM hrc_events WHERE hrc_seq > ?',
                              (hi,)).fetchone()
    finally:
        insert_s = time.monotonic() - t_ins
        db.close()
        os.kill(pid, signal.SIGCONT)
    t0 = time.monotonic()
    head = hrc.get('/v1/events/page', dict(afterSeq=0, limit=1))['head']
    wire = Wire(kernel.socket)
    samples, rss_peak = [], 0
    while True:
        b = ingest_binding(wire)
        at = time.monotonic() - t0
        k = kernel.rss_cpu()
        rss_peak = max(rss_peak, k['rss_mb'])
        samples.append(dict(t=round(at, 2), seq=b['cursor']['seq'], runs=b['runs']['settled'],
                            caught_up=b['caught_up'], err=b['last_error'], rss_mb=k['rss_mb']))
        if b['cursor']['seq'] >= head and b['caught_up']:
            break
        if at > cap_s:
            break
        time.sleep(0.5)
    elapsed = time.monotonic() - t0
    q = seat_query(wire, fields=['sessionRef'])
    wire.close()
    runs = b['runs']['settled'] - b0['runs']['settled']
    db = sqlite3.connect(db_path, timeout=120)
    done = db.execute('SELECT count(*) FROM hrc_events WHERE hrc_seq > ? AND hrc_seq <= ?',
                      (hi, b['cursor']['seq'])).fetchone()[0]
    db.close()
    return dict(appended_rows=appended[0], appended_seq=[appended[1], appended[2]],
                sparse_density=round(appended[0] / (appended[2] - appended[1] + 1), 3),
                template=dict(floor_seq=floor, head_before=hi), insert_s=round(insert_s, 1),
                cursor_before=b0['cursor'], head=head, cursor_after=b['cursor'], caught_up=b['caught_up'],
                catch_up_s=round(elapsed, 2), rows_ingested=done, complete=done == appended[0],
                rows_per_s=round(done / elapsed), ingest_runs=runs, rows_per_run=round(done / max(1, runs)),
                projected_full_s=round(appended[0] / max(1, done / elapsed)), last_error=b['last_error'],
                seats_after=len(q['rows']), kernel_rss_peak_mb=rss_peak, kernel=kernel.rss_cpu(),
                samples=samples[::max(1, len(samples) // 60)])


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--root', default='/tmp/hrc-a5-T-11426')
    p.add_argument('--kernel', default=str(pathlib.Path.home() / '.bun/install/hrc-runtime-current/bin/hrc-kernel'))
    p.add_argument('--out', required=True)
    p.add_argument('--scales', default='1,10')
    p.add_argument('--rebuild-reps', type=int, default=3)
    p.add_argument('--query-levels', default='1,4,16,64')
    p.add_argument('--query-seconds', type=float, default=5)
    p.add_argument('--subscribe-levels', default='1,10,100,250')
    p.add_argument('--sustained-seconds', type=float, default=60)
    p.add_argument('--burst-seconds', type=float, default=10)
    p.add_argument('--memory-levels', default='10,50,100')
    p.add_argument('--memory-cycles', type=int, default=1,
                   help='repeat open/close on the same kernel per kind (use --memory-levels 100 --memory-cycles 2)')
    p.add_argument('--legs', default='', help='comma list of scale legs to run (default: all)')
    p.add_argument('--catch-up-rows', type=int, default=1_580_000, help='0 skips catch-up')
    p.add_argument('--catch-up-cap-s', type=float, default=3600, help='stop timing catch-up after this long')
    a = p.parse_args()
    a.query_levels = [int(x) for x in a.query_levels.split(',')]
    a.subscribe_levels = [int(x) for x in a.subscribe_levels.split(',')]
    a.memory_levels = [int(x) for x in a.memory_levels.split(',')]
    if a.memory_cycles < 1:
        p.error('--memory-cycles must be positive')
    if not a.memory_levels or any(n <= 0 for n in a.memory_levels) or a.memory_levels != sorted(set(a.memory_levels)):
        p.error('--memory-levels must be positive, strictly increasing counts')
    a.legs = set(filter(None, a.legs.split(',')))
    root = pathlib.Path(a.root).resolve()
    live = (pathlib.Path.home() / 'praesidium/var').resolve()
    scratch = live / 'scratch/cardo/T-11449'
    assert pathlib.Path('/tmp').resolve() in root.parents or scratch in root.parents, (
        'the dev root must live under /tmp or ~/praesidium/var/scratch/cardo/T-11449')
    proof = json.loads((root / 'copy-proof.json').read_text())
    assert all(proof['counts'][t] == 0 for t in ['runtimes', 'runs', 'broker_invocations',
                                                  'runtime_operations', 'participant_registrations']), proof
    run_dir, db_path = root / 'run', root / 'state/state.sqlite'
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    resource.setrlimit(resource.RLIMIT_NOFILE, (8192, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))
    hrc = Hrc(str(run_dir / 'hrc.sock'))
    head = hrc.get('/v1/events/page', dict(afterSeq=0, limit=1))
    clear_seed(db_path)
    report = dict(task='T-11426', item='A5', measured_not_gated=True, started=now_iso(), machine=machine_info(),
                  machine_start=machine_state(), root=str(root), copy_proof=proof['counts'],
                  hrc_head=dict(incarnation=head['ledgerIncarnationId'], head=head['head']),
                  kernel_binary=a.kernel, kernel_inputs=((pathlib.Path(a.kernel).parent / 'hrc-kernel.inputs').read_text().strip()
                                 if (pathlib.Path(a.kernel).parent / 'hrc-kernel.inputs').exists() else None),
                  live_set=dict(seats=LIVE_SEATS, runtimes=LIVE_RUNTIMES, projects=LIVE_PROJECTS), scales={})
    kernel = Kernel(a.kernel, run_dir, out)
    seeded, hsids = 0, []
    try:
        kernel.start()
        w = Wire(kernel.socket)
        wait_bootstrapped(w)
        base = counts(w)
        w.close()
        report['copy_baseline_nodes'] = base
        for scale in [int(s) for s in a.scales.split(',')]:
            seats_target, rt_target = LIVE_SEATS * scale, LIVE_RUNTIMES * scale
            add = max(0, seats_target - base['hrc.seat'] - seeded)
            rts = rt_target - len(hsids)
            hsids += seed(db_path, seeded, add, rts, LIVE_PROJECTS * scale)
            seeded += add
            seed_titles(hrc, hsids)
            kernel.stop()
            kernel.start()
            w = Wire(kernel.socket)
            wait_bootstrapped(w)
            w.close()
            print(f'scale x{scale}: seeded {seeded} sessions, {len(hsids)} runtimes', flush=True)
            report['scales'][f'x{scale}'] = dict(seeded_sessions=seeded, seeded_runtimes=len(hsids),
                                                  **scale_legs(kernel, hrc, hsids, a, out, scale))
            (out / 'a5-results.json').write_text(json.dumps(report, indent=2) + '\n')
        if a.catch_up_rows:
            print('catch-up', flush=True)
            report['catch_up'] = dict(machine_before=machine_state(),
                                      **catch_up(kernel, hrc, db_path, a.catch_up_rows, a.catch_up_cap_s))
            report['catch_up']['machine_after'] = machine_state()
    finally:
        kernel.stop()
        report['finished'] = now_iso()
        report['machine_end'] = machine_state()
        (out / 'a5-results.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(dict(out=str(out / 'a5-results.json'))))


if __name__ == '__main__':
    main()
