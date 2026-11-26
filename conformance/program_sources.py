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
