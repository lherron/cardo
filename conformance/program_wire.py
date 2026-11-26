import json
import os
import socket
import threading

from program_process import Host, eventually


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
