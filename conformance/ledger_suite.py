#!/usr/bin/env python3
"""Directory ledger conformance and rerunnable acceptance, using real processes.
Default binaries: ~/.cargo/bin. --binary selects a build-tree proof host.
All synchronization uses replies, caught_up events, process exits or reload events.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile

PASS = []
class Red(AssertionError):
    pass

def check(ok, claim, seen=None):
    if not ok:
        raise Red(f'{claim}: {seen!r}')
    PASS.append(claim)
    print('PASS '+claim, flush=True)

class Wire:
    def __init__(self, path):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.connect(str(path))
        self.file = self.socket.makefile('rwb', buffering=0)
        self.next = 0
    def call(self, op, args=None):
        self.next += 1
        self.file.write((json.dumps({'id':self.next,'op':op,'args':args or {},'caller':'ledger-suite'})+'\n').encode())
        reply = self.recv()
        check(reply.get('id') == self.next, 'reply correlation', reply)
        return reply
    def recv(self):
        line = self.file.readline()
        if not line: raise Red('stream closed before reply/event')
        return json.loads(line)
    def result(self, op, args=None):
        reply = self.call(op,args)
        check(reply.get('ok'),op+' succeeds',reply)
        return reply['result']
    def close(self):
        self.file.close(); self.socket.close()

SCHEMA = {'kind':'object','fields':{'text':{'kind':'string','description':'One line of output.'}},'required':['text']}
SOURCE = '''from cardo import operation, Graph
import os
@operation("lg.append",graph=None)
def append(ctx, row: dict) -> dict:
    """Append a row to the declared ledger.

    :param row: The output row to record.
    """
    return ctx.ledger("lg.output").append(row)
@operation("lg.read",graph=None,effect="read")
def read(ctx, after: dict | None = None, limit: int = 256) -> dict:
    """Read durable output.

    :param after: Exclusive cursor from a previous read or append.
    :param limit: Maximum number of rows.
    """
    return ctx.ledger("lg.output").read(after=after,limit=limit)
@operation("lg.lines",graph=None,long=True,timeout=30)
def lines(ctx, prefix: str, count: int = 20) -> dict:
    """Append output from this independent process.

    :param prefix: Unique writer identity.
    :param count: Number of lines to append.
    """
    for i in range(count): ctx.ledger("lg.output").append({"text":f"{prefix}:{i}"})
    return {"pid":os.getpid(),"count":count}
@operation("lg.summary")
def summary(graph: Graph, text: str) -> dict:
    """Write one summary node.

    :param text: The recorded output summary.
    """
    return graph.propose([{"set":{"id":"summary","type":"lg.summary","payload":{"text":text}}}],value={"summary":text})
@operation("lg.compose",graph=None,long=True,timeout=30)
def compose(ctx) -> dict:
    """Append each output line then commit a summary through the app."""
    for text in ["first line","second line"]: ctx.ledger("lg.output").append({"text":text})
    fence=ctx.app.call("graph.query",{"graph":"ledgergraph"})["fence"]
    return ctx.app.call("lg.summary",{"target":{"fence":fence},"text":"two lines"})
'''
PROGRAM = '''def main(ctx):
    ctx.ledger("lg.output").append({"text":"program row"})
    import threading
    threading.Event().wait()
'''

def save(path, value):
    """An editor's save: a temporary file beside it, renamed over it. A file
    rewritten in place can be read by the watcher while it is still empty, and
    that load refuses `ledger_invalid` before the real change is seen."""
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name('.'+path.name+'.tmp')
    temp.write_text(value if isinstance(value,str) else json.dumps(value))
    os.replace(temp,path)

class Host:
    def __init__(self,binary,root,mode=None):
        self.root=Path(root);self.root.mkdir(parents=True,exist_ok=True)
        self.dir=self.root/'src';self.path=self.root/'s';self.connections=[]
        if not self.dir.exists():
            save(self.dir/'app.json',{'name':'lg','graphs':[{'graph':'ledgergraph'}],'limits':{'long_calls':8}})
            save(self.dir/'ledgers/output.json',{'name':'lg.output','row':SCHEMA})
            save(self.dir/'types/summary.json',{'name':'lg.summary','payload':SCHEMA})
            save(self.dir/'operations/ledger.py',SOURCE)
        self.log=open(self.root/'host.log','a+')
        env={**os.environ}
        if mode:env['CARDO_RUNTIME_BREAK']=mode
        self.process=subprocess.Popen([str(binary),'serve','--protocol','3','--root',str(root),'--socket',str(self.path)],env=env,stdout=subprocess.PIPE,stderr=self.log,text=True)
        line=self.process.stdout.readline()
        if not line:
            self.log.seek(0);raise Red('host did not start: '+self.log.read())
        ready=json.loads(line)
        check(ready['socket']==str(self.path),'reference host serves',ready)
        # A fresh host has no store. Later starts restore the remembered directory.
        w=self.wire()
        if not w.result('kernel.status').get('dirs'):
            w.result('kernel.load',{'path':str(self.dir)})
    def wire(self):
        wire=Wire(self.path);self.connections.append(wire);return wire
    def events(self):
        wire=self.wire();wire.result('events.subscribe');return wire
    def changed(self,events,outcome):
        while True:
            event=events.recv().get('event',{})
            if event.get('kind')=='registry.reloaded' and event.get('detail',{}).get('outcome')==outcome:return event
    def rows(self,after=None):return self.wire().result('lg.read',{'limit':10000,**({'after':after} if after is not None else {})})
    def follow(self,after):
        wire=self.wire()
        wire.result('events.subscribe',{'source':'lg.output','after':after['seq'],'incarnation':after['incarnation']})
        rows=[]
        while True:
            event=wire.recv().get('event',{})
            if event.get('kind')=='ledger.row':rows.append(event)
            elif event.get('kind')=='caught_up':return rows,event
            elif event.get('kind')=='lag':raise Red(f'follow lagged: {event}')
    def stop(self):
        for wire in self.connections:wire.close()
        self.connections=[]
        if self.process.poll() is None:self.process.terminate()
        self.process.wait();self.process.stdout.close();self.log.close()

def cli_follow(cli,host,after):
    run=subprocess.run([str(cli),'--root',str(host.root),'cardo-proof','follow','lg.output','--after',after,'--for','1'],capture_output=True,text=True)
    check(run.returncode in (0,3),'CLI follow succeeds',run.stdout+run.stderr)
    return [json.loads(line) for line in run.stdout.splitlines()]

def row_check(binary,root,mode=None):
    h=Host(binary,root,mode)
    try:
        before=h.rows()['rows']
        reply=h.wire().call('lg.append',{'row':{'text':42}})
        check(reply.get('error',{}).get('code')=='ledger_row_invalid','ledger-schema: invalid row refuses',reply)
        check(bool(reply['error']['details']['violations'][0]['fix']),'row refusal carries fix',reply)
        check(h.rows()['rows']==before,'invalid row appends nothing')
    finally:h.stop()

def resume_check(binary,root,mode=None,cli=None):
    h=Host(binary,root,mode)
    try:
        cursor=h.wire().result('lg.append',{'row':{'text':'one'}})
        token = None
        if cli:
            lines = cli_follow(cli,h,'start')
            check([line['row']['payload']['text'] for line in lines if 'row' in line]==['one'],'CLI initial follow reads first row',lines)
            token=lines[-1]['end']['cursor']
        h.wire().result('lg.append',{'row':{'text':'two'}})
    finally:h.stop()
    h=Host(binary,root,mode)
    try:
        rows,caught=h.follow(cursor)
        check([r['row']['payload']['text'] for r in rows]==['two'],'ledger-resume: restart skips and repeats nothing',rows)
        check(caught['cursor']==rows[-1]['cursor'],'caught_up retains durable cursor',caught)
        if cli:
            lines=cli_follow(cli,h,token)
            check([line['row']['payload']['text'] for line in lines if 'row' in line]==['two'],'CLI cursor resumes across kernel restart without skips or repeats',lines)
    finally:h.stop()

def full_check(binary,root,cli=None):
    h=Host(binary,root)
    try:
        w=h.wire();events=h.events()
        source=next(s for s in w.result('registry.discover')['sources'] if s['name']=='lg.output')
        check(source['durability']=='ledger','discovery declares directory source',source)
        check(w.result('lg.compose')=={'summary':'two lines'},'long operation appends then writes summary through ctx.app')
        check([r['row']['text'] for r in h.rows()['rows']]==['first line','second line'],'line output is durable')
        summary=w.result('graph.query',{'graph':'ledgergraph'})
        check(any(n.get('id')=='summary' and n['payload']['text']=='two lines' for n in summary['rows']),'summary node exists',summary)
        # Independent long-call processes append simultaneously, sharing the pinned writer.
        def writer(i):
            wire=Wire(h.path)
            try:return wire.result('lg.lines',{'prefix':f'p{i}','count':25})
            finally:wire.close()
        with ThreadPoolExecutor(max_workers=6) as pool:results=list(pool.map(writer,range(6)))
        check(len({r['pid'] for r in results})==6,'six independent writer processes',results)
        texts=[r['row']['text'] for r in h.rows()['rows']]
        expected={f'p{i}:{n}' for i in range(6) for n in range(25)}
        check(expected.issubset(texts) and len(texts)==152 and len(set(texts))==152,'concurrent appends lose and repeat nothing',len(texts))
        save(h.dir/'programs/record.py',PROGRAM)
        # Wait for the program supervisor to publish its restart, then follow the durable row.
        cursor=h.rows()['cursor'];stream=h.wire()
        stream.result('events.subscribe',{'source':'lg.output','after':0,'incarnation':cursor['incarnation']})
        while True:
            event=stream.recv().get('event',{})
            if event.get('kind')=='ledger.row' and event['row']['payload']=={'text':'program row'}:break
        check(True,'program context appends durable output')
        # Hot-add a ledger, then add an optional field to the existing ledger.
        save(h.dir/'ledgers/more.json',{'name':'lg.more','row':SCHEMA})
        h.changed(events,'reloaded')
        check(any(s['name']=='lg.more' for s in w.result('registry.discover')['sources']),'watcher hot-adds ledger source')
        optional=json.loads(json.dumps(SCHEMA));optional['fields']['tag']={'kind':'string','description':'Optional tag.'}
        save(h.dir/'ledgers/output.json',{'name':'lg.output','row':optional});h.changed(events,'reloaded')
        w.result('lg.append',{'row':{'text':'optional','tag':'ok'}})
        changed=json.loads(json.dumps(optional));changed['fields']['text']['kind']='integer'
        save(h.dir/'ledgers/output.json',{'name':'lg.output','row':changed})
        refused=h.changed(events,'refused')
        check(refused['detail']['code']=='ledger_schema_changed','changed row type refuses hot reload',refused)
        check('new ledger' in refused['detail']['violations'][0]['fix'],'schema refusal says declare new ledger',refused)
        w.result('lg.append',{'row':{'text':'old schema still works'}})
        before=h.rows()['rows']
        page=w.result('lg.read',{'limit':1})
        next_page=w.result('lg.read',{'limit':1,'after':page['cursor']})
        check(page['rows']+next_page['rows']==before[:2],'read pagination uses exclusive durable cursor')
        invalid=w.call('lg.read',{'limit':0})
        check(invalid.get('error',{}).get('code')=='invalid_argument','read refuses invalid limit with fix',invalid)
        save(h.dir/'ledgers/output.json',{'name':'lg.output','row':optional})
        h.changed(events,'reloaded')
        if cli:
            lines=cli_follow(cli,h,'start')
            check(any(line.get('row',{}).get('payload',{}).get('text')=='first line' for line in lines),'CLI follow prints durable rows',lines)
        w.result('kernel.unload',{'name':'lg'})
        unknown=h.wire().call('events.subscribe',{'source':'lg.output'})
        check(unknown.get('error',{}).get('code')=='source_unknown','unload removes source declaration',unknown)
        w.result('kernel.load',{'path':str(h.dir)})
        check(h.rows()['rows'][:len(before)]==before,'reload retains old rows and cursors')
        # Bad declaration must fail both offline and live load.
        bad=h.root/'bad'
        save(bad/'app.json',{'name':'bad'})
        save(bad/'operations/x.py','from cardo import operation\n@operation("bad.write")\ndef write(ctx, graph):\n    """Ask a graph write for a ledger."""\n    return ctx.ledger("bad.output").append({})\n')
        refusal=w.call('kernel.load',{'path':str(bad)})
        check(refusal.get('error',{}).get('code')=='ledger_in_write','graph write context refuses at load',refusal)
        foreign=h.root/'foreign';save(foreign/'app.json',{'name':'foreign'});save(foreign/'ledgers/x.json',{'name':'another.output','row':SCHEMA})
        refusal=w.call('kernel.load',{'path':str(foreign)})
        check(refusal.get('error',{}).get('code')=='foreign_prefix','foreign ledger prefix refuses',refusal)
        # Persisted schema still protects retained rows after unload/reload.
        w.result('kernel.unload',{'name':'lg'})
        save(h.dir/'ledgers/output.json',{'name':'lg.output','row':changed})
        refusal=w.call('kernel.load',{'path':str(h.dir)})
        check(refusal.get('error',{}).get('code')=='ledger_schema_changed','incompatible schema cannot bypass check through unload',refusal)
    finally:h.stop()

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin',default=str(Path.home()/'.cargo/bin'))
    parser.add_argument('--binary');parser.add_argument('--red-binary');parser.add_argument('--workdir');parser.add_argument('--log-dir');parser.add_argument('--result')
    args=parser.parse_args();binary=Path(args.binary or Path(args.bin)/'cardo-proof').resolve()
    cli=None if args.binary else Path(args.bin).resolve()/'cardo'
    root=Path(args.workdir or tempfile.mkdtemp(prefix='c58-',dir='/tmp'));root.mkdir(parents=True,exist_ok=True)
    row_check(binary,root/'row');resume_check(binary,root/'resume',cli=cli);full_check(binary,root/'full',cli)
    if args.red_binary:
        logs=Path(args.log_dir or root/'red');logs.mkdir(parents=True,exist_ok=True)
        for mode,run,claim in [('ledger_invalid_row',row_check,'ledger-schema:'),('ledger_repeat_cursor',resume_check,'ledger-resume:')]:
            try:run(Path(args.red_binary).resolve(),root/mode,mode)
            except Red as error:
                check(claim in str(error),'break hits intended ledger assertion',str(error))
                (logs/(mode+'.red.log')).write_text(str(error)+'\n')
            else:raise Red(mode+' did not falsify conformance')
    result={'passed':PASS,'workdir':str(root),'binary':str(binary)}
    if args.result:Path(args.result).write_text(json.dumps(result,indent=2)+'\n')
    print('PASS directory-ledgers',flush=True)

if __name__=='__main__':main()
