#!/usr/bin/env python3
"""Joints gate: real local apps, atomic source checkpoints and live CLI.
Default: installed binaries and installed Python package. No third-party imports.
"""
import argparse
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile


def require(ok, claim, seen=None):
    if not ok:
        raise AssertionError(f'{claim}: {seen!r}')
    if claim != 'wire correlation' and not claim.endswith(' succeeds') and claim != 'feed wait event':
        print('PASS '+claim, flush=True)


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(data if isinstance(data, str) else json.dumps(data))


class Wire:
    def __init__(self, path, owner=None):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(30)
        self.socket.connect(str(path))
        self.file = self.socket.makefile('rwb', buffering=0)
        self.owner = owner
        self.id = 0
    def call(self, op, args=None):
        self.id += 1
        request = dict(id=self.id, op=op, args=args or {}, caller='joints-suite')
        if self.owner: request['owner'] = self.owner
        self.file.write((json.dumps(request)+'\n').encode())
        result = self.recv()
        require(result.get('id') == self.id, 'wire correlation', result)
        return result
    def result(self, op, args=None):
        reply = self.call(op, args)
        require(reply.get('ok'), op+' succeeds', reply)
        return reply['result']
    def recv(self):
        line = self.file.readline()
        if not line: raise AssertionError('unexpected stream EOF')
        return json.loads(line)
    def close(self):
        self.file.close()
        self.socket.close()


class Host:
    def __init__(self, cli, root, directory, suffix, env, prefix=None):
        self.path = root / suffix
        self.log = open(root / (suffix+'.log'), 'a+')
        self.process = subprocess.Popen([*(prefix or [str(cli), 'serve', str(directory)]), '--root', str(root),
            '--socket', str(self.path)], env=env, stdout=subprocess.PIPE, stderr=self.log, text=True)
        if not select.select([self.process.stdout], [], [], 30)[0]:
            raise AssertionError('host startup stalled: '+str(directory))
        line = self.process.stdout.readline()
        if not line:
            self.log.seek(0)
            raise AssertionError('host failed: '+self.log.read())
        require(json.loads(line).get('socket') == str(self.path), 'host ready', line)
    def stop(self, kill=False):
        if self.process.poll() not in (None, 0) and not self.log.closed:
            self.log.seek(0); print(self.log.read(), file=sys.stderr)
        if self.process.poll() is None:
            self.process.kill() if kill else self.process.terminate()
        self.process.wait(timeout=30)
        self.process.stdout.close()
        self.log.close()


def call(host, op, args=None):
    w = Wire(host.path)
    try: return w.result(op, args)
    finally: w.close()


def write(host, op, args):
    fence = call(host, 'graph.query', {'graph':'g'})['fence']
    return call(host, op, {**args, 'target':{'fence':fence}})


def await_rows(host, count):
    # Subscribe before reading. An event is the wait, never a polling sleep.
    w = Wire(host.path)
    try:
        w.result('events.subscribe')
        while True:
            rows = call(host, 'graph.query', {'graph':'g','type':'dest.item'})['rows']
            if len(rows) == count: return rows
            event = w.recv()
            require(not event.get('error'), 'feed wait event', event)
            health = call(host, 'kernel.health')
            errors = [f for f in health.get('feeds', []) if f.get('last_error')]
            if errors and any(f['last_error']['code'] not in ('program_unavailable', 'source_unavailable') for f in errors):
                raise AssertionError('feed failed: '+json.dumps(health))
    finally: w.close()


SOURCE = '''from cardo import operation
@operation("origin.append", graph=None)
def append(ctx, row: dict) -> dict:
    """Append a source row.

    :param row: One row.
    """
    return ctx.ledger("origin.events").append(row)
'''
MAPPER = '''from cardo import operation
import uuid
@operation("dest.ingest", graph=None, effect="read")
def ingest(ctx, rows: list) -> list:
    """Turn source rows into keyed nodes.

    :param rows: Source ledger payloads or query nodes.
    """
    assert ctx.caller == 'cardo.sources.app'
    edits=[]
    for row in rows:
        payload=dict(row.get("payload",row))
        payload["mapped"]=str(uuid.uuid4())
        key={"key":payload["key"]}
        if row.get("removed"):
            edits.append({"kind":"remove_by_key","type":"dest.item","key":key})
        else:
            edits.append({"kind":"upsert","type":"dest.item","key":key,"payload":payload,"domain":{}})
    return edits
'''


def setup(root, query=False, mode=None):
    a, b = root/'a', root/'b'
    payload = {'kind':'object','fields':{'key':{'kind':'string','description':'Natural identity.'}, 'source':{'kind':'address','type':'origin.item','description':'Source node.'}},'required':['key']}
    save(a/'app.json', {'name':'origin','graphs':[{'graph':'g'}]})
    save(a/'types/item.json', {'name':'origin.item','payload':payload})
    save(a/'ledgers/events.json', {'name':'origin.events','row':payload})
    save(a/'operations/write.py', SOURCE)
    source = {'app':'origin','query':{'type':'origin.item','graph':'g'}} if query else {'app':'origin','ledger':'origin.events'}
    save(b/'app.json', {'name':'dest','graphs':[{'graph':'g'}], 'feeds':[{'name':'mirror','into':'g','operation':'dest.ingest','source':source}]})
    dest_payload=json.loads(json.dumps(payload))
    dest_payload['fields']['mapped']={'kind':'string','description':'Mapper invocation evidence.'}
    if mode == 'wrong_address': dest_payload['fields']['source']={'kind':'json','description':'Broken unchecked address.'}
    if mode == 'destination_commit':
        save(b/'rules.py', '''from cardo import Violation
def validate(graph, changes):
    if 'offline' in changes.created:
        return [Violation('offline.source','destination_unavailable','destination is unavailable','start the destination before committing')]
    return []
''')
    save(b/'types/item.json', {'node_types':[{'name':'dest.item','payload':dest_payload,'natural_key':['key'],'family':'dest.items'}],
        'node_families':[{'name':'dest.items','domain_attributes':{'kind':'object','fields':{'source':{'kind':'string'}},'required':['source']}}]})
    save(b/'operations/ingest.py', MAPPER)
    return a, b


def cli_run(cli, root, *args):
    run = subprocess.run([str(cli), '--root', str(root), *args], capture_output=True, text=True)
    require(run.returncode == 0, 'CLI '+' '.join(args), run.stdout+run.stderr)
    return json.loads(run.stdout)


def run(cli, root, env, query=False, mode=None):
    a_dir, b_dir = setup(root, query, mode)
    a = Host(cli, root, a_dir, 'as', env)
    b = None
    routed = None
    try:
        write(a, 'node.set', {'id':'target','type':'origin.item','payload':{'key':'target'}})
        b = Host(cli, root, b_dir, 'bs', env)
        if mode == 'wrong_address':
            w=Wire(b.path)
            fence=w.result('graph.query',{'graph':'g'})['fence']
            invalid=w.call('node.set',{'target':{'fence':fence},'id':'invalid','type':'dest.item','domain':{'source':'manual'},'payload':{'key':'bad','source':{'mount':42}}})
            w.close()
            require(not invalid.get('ok'),'wrong address shape refuses',invalid)
            return
        address = {'mount':'origin','graph':'g','id':'target'}
        if query:
            rows = await_rows(b, 1)
            # Same natural key must be stable in this scenario.
            write(a, 'node.patch', {'id':'target','set':{'source':address}})
            events = Wire(b.path)
            events.result('events.subscribe')
            while True:
                rows = call(b,'graph.query',{'graph':'g','type':'dest.item'})['rows']
                if any(r['payload'].get('source') == address for r in rows): break
                events.recv()
            events.close()
            require(len(rows) == 1, 'query source upserts by natural key', rows)
            return
        for i in range(10): call(a, 'origin.append', {'row':{'key':str(i),'source':address}})
        rows = await_rows(b, 10)
        require(len({r['id'] for r in rows}) == 10, 'ledger rows occur exactly once')
        before={r['id']:r['payload'] for r in rows}
        b.stop(kill=True); b = None
        if mode == 'feed_replay':
            def rewind(value):
                if isinstance(value,dict):
                    if value.get('type')=='cardo.ingest_cursor': value['payload']['cursor']['seq']=0
                    for child in value.values(): rewind(child)
                elif isinstance(value,list):
                    for child in value: rewind(child)
            files=list((root/'state').rglob('*.doms.json'))
            require(files,'fault fixture finds saved graphs')
            for file in files:
                data=json.loads(file.read_text()); rewind(data); save(file,data)
        for i in range(10,30): call(a,'origin.append',{'row':{'key':str(i),'source':address}})
        b = Host(cli, root, b_dir, 'bs', env)
        rows = await_rows(b,30)
        require(all(r['payload']==before[r['id']] for r in rows if r['id'] in before), 'feed restart repeats no committed row', rows)
        require({r['payload']['key'] for r in rows} == {str(i) for i in range(30)}, 'restart skips and repeats no source row', rows)
        discovery=call(b,'registry.discover')
        declared=next(t for t in discovery['node_types'] if t['name']=='dest.item')
        require(declared['address_fields']==[{'field':'source','type':'origin.item'}], 'discovery lists typed address fields', declared)
        card=cli_run(cli,root,'dest','card')
        require('dest.item.source -> address(origin.item)' in json.dumps(card),'card shows address field',card)
        mapped = cli_run(cli, root, 'map')
        require(any(m['mount']=='dest' and m['addresses'] and m['feeds'] for m in mapped['mounts']), 'map shows feed and address declaration', mapped)
        counts = cli_run(cli,root,'dest','check-addresses')
        require(counts['counts'][0]['count']==30 and not counts['failures'], 'addresses counted by destination', counts)
        resolved = cli_run(cli, root, 'dest','resolve',rows[0]['id'],'source')
        require(resolved['node']['id']=='target','resolve follows address',resolved)
        routed = Host(cli, root, None, 'rs', env, [str(cli.with_name('cardo-proof')), 'serve', '--protocol', '3', '--routed', '--no-default'])
        route = Wire(routed.path, 'a')
        route.result('graph.open', {'graph':'r','durability':{'mode':'per_commit','path':str(root/'owned.json')}})
        route.result('registry.enable', {'provider':'joined','version':'1','node_types':[{'name':'joined.item','schema_version':1,'edits':'generic','root':True,'payload':{'kind':'object','fields':{}}}]})
        fence=route.result('graph.query',{'graph':'r'})['fence']
        route.result('node.set',{'target':{'fence':fence},'id':'owned','type':'joined.item','payload':{}})
        route.close()
        write(b,'node.set',{'id':'named-owner','type':'dest.item','domain':{'source':'manual'},'payload':{'key':'named-owner','source':{'mount':'cardo-proof','owner':'a','graph':'r','id':'owned'}}})
        resolved=cli_run(cli,root,'dest','resolve','named-owner','source')
        require(resolved['node']['id']=='owned','resolve sends named owner',resolved)
        import shutil
        bad=root/'missing'
        shutil.copytree(b_dir,bad)
        for path in bad.rglob('*'):
            if path.is_file(): path.write_text(path.read_text().replace('dest','missing'))
        declaration=json.loads((bad/'app.json').read_text())
        declaration['graphs']=[{'graph':'missing'}]
        declaration['feeds'][0].update(into='missing',source={'app':'cardo-proof','query':{'type':'joined.item','graph':'r'}})
        save(bad/'app.json',declaration)
        refusal=Wire(a.path)
        reply=refusal.call('kernel.load',{'path':str(bad)})
        refusal.close()
        require(reply.get('error',{}).get('code')=='owner_required','unqualified multi-owner source refuses load',reply)
        write(a,'node.remove',{'id':'target'})
        dangling = cli_run(cli, root, 'dest','check-addresses')
        require(all(f['state']=='dangling' for f in dangling['failures']) and len(dangling['failures'])==30, 'deleted destination is dangling', dangling)
        a.stop(kill=True)
        unavailable = cli_run(cli, root, 'dest','check-addresses')
        require(all(f['state']=='unreachable' for f in unavailable['failures']), 'stopped mount is unreachable', unavailable)
        events = Wire(b.path); events.result('events.subscribe')
        while True:
            health = call(b,'kernel.health')
            status=call(b,'kernel.status')
            if any(f['state']=='source_unavailable' for f in health['feeds']) and any(f['state']=='source_unavailable' for f in status['feeds']): break
            events.recv()
        events.close()
        require(call(b,'graph.query',{'graph':'g'})['rows'], 'consumer serves while source unavailable')
        a = Host(cli,root,a_dir,'as',env)
        call(a,'origin.append',{'row':{'key':'after-return','source':address}})
        resumed=await_rows(b,32)
        require(all(r['payload']==before[r['id']] for r in resumed if r['id'] in before), 'source restart repeats no committed row')
        require(True,'feed catches up after source returns')
        # Shape-only validation: an absent destination never prevents commit.
        try:
            reply = write(b,'node.set',{'id':'offline','type':'dest.item','domain':{'source':'manual'},'payload':{'key':'offline','source':{'mount':'absent','graph':'g','id':'x'}}})
        except AssertionError as error:
            raise AssertionError('commit never contacts destination: '+str(error)) from error
        require(reply is not None,'commit never contacts destination')
        w=Wire(b.path)
        fence=w.result('graph.query',{'graph':'g'})['fence']
        invalid=w.call('node.set',{'target':{'fence':fence},'id':'invalid','type':'dest.item','domain':{'source':'manual'},'payload':{'key':'bad','source':{'mount':42}}})
        w.close()
        require(not invalid.get('ok'),'wrong address shape refuses',invalid)
        # A consumer graph moves whole, with its checkpoint; the directory's
        # path and the consumer mount both change, while its stream does not.
        saved={r['id']:r['payload'] for r in call(b,'graph.query',{'graph':'g','type':'dest.item'})['rows']}
        old_id=next(iter(saved))
        b.stop(); b=None
        cli_run(cli,root,'graphs','move','dest/g','dest:new')
        moved=root/'moved'
        shutil.copytree(b_dir,moved)
        b=Host(cli,root,moved,'ms',env,[str(cli),'serve',str(moved),'--instance','new'])
        call(a,'origin.append',{'row':{'key':'after-move','source':address}})
        moved_rows=await_rows(b,len(saved)+1)
        require(all(r['payload']==saved[r['id']] for r in moved_rows if r['id'] in saved),'moving graph preserves feed checkpoint')
        write(a,'node.set',{'id':'old-destination','type':'origin.item','payload':{'key':'old-destination','source':{'mount':'dest','graph':'g','id':old_id}}})
        old=cli_run(cli,root,'origin','check-addresses')
        require(any(f['address']['mount']=='dest' and f['state']=='unreachable' for f in old['failures']), 'moved destination leaves old mount unreachable', old)
    finally:
        if b: b.stop()
        if routed: routed.stop()
        a.stop()


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--bin-dir', type=Path, default=Path.home()/'.cargo/bin')
    p.add_argument('--package', type=Path)
    p.add_argument('--break', dest='mode', choices=['wrong_address','destination_commit','feed_replay'])
    p.add_argument('--prove-red', action='store_true')
    p.add_argument('--log-dir', type=Path)
    args=p.parse_args()
    package=args.package or Path.home()/'.cargo/lib/cardo/python'
    sys.path.insert(0,str(package))
    import cardo
    require(str(package) in str(cardo.__file__), 'uses requested Python package', cardo.__file__)
    env={**os.environ,'CARDO_PYTHON':sys.executable,'CARDO_PYTHON_PACKAGE':str(package),'PYTHONDONTWRITEBYTECODE':'1','CARDO_PROOF_PYTHON':sys.executable,'CARDO_PROOF_PACKAGE_DIR':str(package)}
    for query in ((False,) if args.mode else (False,True)):
        with tempfile.TemporaryDirectory(prefix='cj-',dir='/tmp') as work:
            run(args.bin_dir.resolve()/'cardo',Path(work),env,query,args.mode)
    print('PASS joining gate 4',flush=True)
    if args.prove_red:
        claims={'wrong_address':'wrong address shape refuses', 'destination_commit':'commit never contacts destination', 'feed_replay':'feed restart repeats no committed row'}
        for mode,claim in claims.items():
            command=[sys.executable,__file__,'--bin-dir',str(args.bin_dir),'--package',str(package),'--break',mode]
            run_red=subprocess.run(command,capture_output=True,text=True)
            output=run_red.stdout+run_red.stderr
            if args.log_dir:
                args.log_dir.mkdir(parents=True,exist_ok=True)
                (args.log_dir/(mode+'.red.log')).write_text(output)
            require(run_red.returncode != 0 and ('AssertionError: '+claim) in output, 'RED '+mode, output[-4000:])


if __name__=='__main__': main()
