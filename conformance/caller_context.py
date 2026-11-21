#!/usr/bin/env python3
"""Opaque caller transport on real App/parts hosts. Stdlib only."""
import argparse
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile

from harness import Red, check

ADMITTED = {'principal':'host','scope':{'task':'caller-proof'}}
SOURCE = '''from cardo import operation, Graph
@operation("who.short", graph=None, effect="read", example={})
def short(ctx):
    """Read caller from an unfenced handler."""
    return {"caller":ctx.caller}
@operation("who.graph", effect="read")
def graph(graph: Graph, ctx):
    """Read caller beside a graph snapshot."""
    return {"caller":ctx.caller}
@operation("who.long", graph=None, long=True, timeout=10)
def long(ctx):
    """Read caller from an independent process."""
    return {"caller":ctx.caller}
@operation("who.indirect")
def indirect(ctx, graph: Graph):
    """Attempt an indirect ledger access without changing the graph."""
    return getattr(ctx, "led" + "ger")("who.output").append({})
'''
PROGRAM = '''from cardo import operation
@operation("who.program", graph=None, effect="read")
def identity(ctx):
    """Read caller from a program contribution."""
    return {"caller":ctx.caller}
def main(program):
    while not program.stopping:
        program.wait(60)
'''

REFUSAL_CLASS = '''
from cardo.wire import Refused

class ProductRejected(Refused):
    code = 'edit_rejected'

def refusal_class(ctx):
    try:
        ctx.app.call('who.reject')
    except Refused as error:
        assert error.code == 'edit_rejected'
        return {'class': type(error).__name__, 'typed': type(error) is ProductRejected}
    raise AssertionError('who.reject did not refuse')
'''
REGISTER_ERRORS = '''
from cardo import use_errors
from types import SimpleNamespace

use_errors(SimpleNamespace(ERRORS={ProductRejected.code: ProductRejected}))
'''
HANDLER_REFUSALS = '''
from cardo import Refusal

@operation('who.reject', graph=None, effect='read')
def reject():
    """Refuse a product call."""
    raise Refusal('edit_rejected', 'edit rejected', 'change the edit')

@operation('who.long_refusal', graph=None, effect='read', long=True, timeout=10)
def long_refusal(ctx):
    """Read the refusal class through the long handler context."""
    return refusal_class(ctx)
'''
PROGRAM_REFUSALS = '''
@operation('who.program_refusal', graph=None, effect='read')
def program_refusal(ctx):
    """Read the refusal class through the program handler context."""
    return refusal_class(ctx)
'''

class Wire:
    def __init__(self, path):
        self.socket = socket.socket(socket.AF_UNIX); self.socket.settimeout(30)
        self.socket.connect(str(path)); self.file = self.socket.makefile('rwb',buffering=0)
        self.index = 0
    def call(self, op, args=None, **extra):
        self.index += 1
        self.file.write((json.dumps({'id':self.index,'op':op,'args':args or {},**extra})+'\n').encode())
        return self.recv()
    def recv(self):
        line = self.file.readline(); check(bool(line),'wire remains open'); return json.loads(line)
    def result(self, op, args=None, **extra):
        reply = self.call(op,args,**extra); check(reply.get('ok'), op+' succeeds',reply); return reply['result']
    def event(self, kind):
        while True:
            event=self.recv().get('event',{})
            if event.get('kind')==kind:return event
    def close(self):
        self.file.close(); self.socket.close()

class Host:
    def __init__(self,binary,root,mode=None,stock=False,parts=False):
        self.root=Path(root);self.root.mkdir(parents=True)
        self.log=open(self.root/'host.log','w+'); self.wires=[]
        env={**os.environ}
        if mode:env['CARDO_RUNTIME_BREAK']=mode
        self.process=subprocess.Popen([str(binary),'caller-fixture','--root',str(root),'--socket',str(Path(root)/'s'),
            *(['--stock'] if stock else []),*(['--parts'] if parts else [])],
            stdout=subprocess.PIPE,stderr=self.log,text=True,env=env)
        check(select.select([self.process.stdout],[],[],30)[0],'caller host ready')
        line=self.process.stdout.readline()
        if not line:
            self.log.seek(0);raise Red('caller host starts: '+self.log.read())
        self.path=json.loads(line)['socket']
    def wire(self):
        w=Wire(self.path);self.wires.append(w);return w
    def load(self, *, source=SOURCE, program=PROGRAM):
        directory=self.root/'src';(directory/'operations').mkdir(parents=True);(directory/'programs').mkdir()
        (directory/'app.json').write_text(json.dumps({'name':'who','graphs':[{'graph':'who'}]}))
        (directory/'operations/caller.py').write_text(source)
        (directory/'programs/identity.py').write_text(program)
        events=self.wire();events.result('events.subscribe')
        self.wire().result('kernel.load',{'path':str(directory)})
        events.event('registry.changed');events.event('registry.changed')
    def stop(self):
        for w in self.wires:w.close()
        if self.process.poll() is None:self.process.terminate()
        self.process.wait(timeout=30);self.process.stdout.close();self.log.close()


def context_errors(binary, root):
    for registered in (False, True):
        host = Host(binary, root / ('typed' if registered else 'generated'))
        try:
            common = REFUSAL_CLASS + (REGISTER_ERRORS if registered else '')
            host.load(source=SOURCE + common + HANDLER_REFUSALS,
                      program=PROGRAM + common + PROGRAM_REFUSALS)
            expected = {'class': 'ProductRejected' if registered else 'EditRejected',
                        'typed': registered}
            wire = host.wire()
            for op in ('who.long_refusal', 'who.program_refusal'):
                result = wire.result(op)
                check(result == expected, f'{op}: ctx.app raises the expected refusal class', result)
        finally:
            host.stop()


def schema(w):
    catalog=w.result('registry.discover')
    for op in ['who.short','who.graph','who.long','who.program']:
        entry=next(e for e in catalog['operations'] if e['name']==op)
        check(not {'ctx','caller'} & set(entry['input']['fields']), 'caller-schema: context is outside discovery',entry)
        described=w.result('registry.discover',{'operation':op})['operation']
        check(not {'ctx','caller'} & set(described['input']['fields']), 'caller-schema: context is outside describe',described)
        for example in entry.get('examples',[]):
            check(not {'ctx','caller'} & set(example.get('args',{})), 'examples contain only client inputs',example)

def run(binary,root,mode=None,stock=False,parts=False,cli=None):
    host=Host(binary,root,mode,stock,parts)
    try:
        w=host.wire();host.load()
        expected=None if stock else ADMITTED
        check(w.result('identity.short')=={'caller':expected}, 'caller-admission: absent caller replaced by host',expected)
        sent={'principal':'forged','scope':['opaque',4]}
        expected=sent if stock else ADMITTED
        for op,args in [('identity.short',{}),('identity.graph',{'graph':'identity'}),('identity.long',{}),
                        ('who.short',{}),('who.graph',{'graph':'who'}),('who.long',{}),('who.program',{})]:
            seen=w.result(op,args,caller=sent)
            check(seen=={'caller':expected},'caller-admission: opaque caller reaches '+op,seen)
            if stock:check(w.result(op,args)=={'caller':None},'absent caller is None in '+op)
        schema(w)
        for field in ['ctx','caller']:
            reply=w.call('who.short',{field:sent},caller=sent)
            check(not reply.get('ok') and any(v.get('fix') for v in reply.get('error',{}).get('details',{}).get('violations',[])),
                  'undeclared '+field+' argument refuses with fix',reply)
        before=w.result('graph.query',{'graph':'who'})
        reply=w.call('who.indirect',{'target':{'fence':before['fence']}})
        check(reply.get('error',{}).get('code')=='ledger_unavailable','indirect ledger access refuses at call',reply)
        fix=json.dumps(reply['error']['details'])
        check(all(word in fix for word in ['unfenced handler','long operation','program']),'ledger refusal names allowed append contexts',reply)
        after=w.result('graph.query',{'graph':'who'})
        check(all(after[k]==before[k] for k in ['fence','rows']),'refused ledger access leaves graph unchanged',{'before':before,'after':after})
        events=host.wire();events.result('events.subscribe')
        check(w.result('who.long',caller=sent)=={'caller':expected},'long caller returned')
        started=events.event('call.started')
        check(started['caller']==expected,'call.started reports admitted opaque caller',started)
        if cli and not parts:
            described=subprocess.run([str(cli),'--root',str(root),'caller-fixture','describe','who.short'],capture_output=True,text=True)
            check(described.returncode==0,'CLI describe succeeds',described.stdout+described.stderr)
            check(not {'ctx','caller'} & set(json.loads(described.stdout)['operation']['input']['fields']),
                  'CLI describe hides context',described.stdout)
            p=subprocess.run([str(cli),'--root',str(root),'caller-fixture','who','short','--help'],capture_output=True,text=True)
            check(p.returncode==0 and '--ctx' not in p.stdout and '--caller' not in p.stdout,'generated CLI help hides context',p.stdout+p.stderr)
        print('PASS caller context '+('stock' if stock else 'parts' if parts else 'App'),flush=True)
    finally:host.stop()

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binary',required=True);p.add_argument('--red-binary');p.add_argument('--cli');p.add_argument('--workdir',required=True);p.add_argument('--log-dir');args=p.parse_args()
    binary=Path(args.binary).resolve();root=Path(args.workdir);cli=Path(args.cli).resolve() if args.cli else None
    run(binary,root/'stock',stock=True,cli=cli);run(binary,root/'app',cli=cli);run(binary,root/'parts',parts=True)
    context_errors(binary, root / 'errors')
    print('PASS caller context error table', flush=True)
    if args.red_binary:
        for mode,claim in [('caller_admission','caller-admission:'),('caller_schema','caller-schema:')]:
            try:run(Path(args.red_binary).resolve(),root/mode,mode)
            except Red as error:
                check(claim in str(error),'caller break hits its own assertion',str(error))
                if args.log_dir:
                    Path(args.log_dir).mkdir(parents=True,exist_ok=True);(Path(args.log_dir)/(mode+'.red.log')).write_text(str(error)+'\n')
                print('PASS caller context break '+mode,flush=True)
            else:raise Red('caller break stayed green: '+mode)
if __name__=='__main__':
    try:main()
    except Red as error:print('FAIL '+str(error),file=sys.stderr);sys.exit(1)
