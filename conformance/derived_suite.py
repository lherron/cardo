#!/usr/bin/env python3
"""Derived work acceptance. --bin DIR defaults to the installed ~/.cargo/bin.
With --only eager, session or reload, runs that conformance class only.
Break proofs are made by the conformance break proxy, not production flags.
"""
import argparse, json, os, subprocess, tempfile, time, sys
from pathlib import Path

import json
import socket

from harness import listening


class Wire:
    def __init__(self, path, timeout=30):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(path)
        self.file = self.sock.makefile("rw")  # buffered: one read per line
        self.next = 0

    def call(self, op, args=None, **envelope):
        self.next += 1
        request = {"id": self.next, "op": op, "args": args or {}, **envelope}
        self.file.write(json.dumps(request) + "\n")
        self.file.flush()
        line = self.file.readline()
        if not line:
            raise EOFError(f"{op}: the kernel closed the connection")
        return json.loads(line)

    def ok(self, op, args=None, **envelope):
        reply = self.call(op, args, **envelope)
        if reply.get("ok") is not True:
            raise AssertionError(f"{op} refused: {json.dumps(reply)}")
        return reply["result"]

    def close(self):
        self.sock.close()


def run(binary, only, broken=False):
 with tempfile.TemporaryDirectory(prefix='c79-',dir='/tmp') as root:
  err=open(root+'/stderr','w')
  p=subprocess.Popen([binary,'derived-app','--root',root],stdout=subprocess.PIPE,stderr=err,text=True)
  proxy=None
  try:
   ready=p.stdout.readline(); assert 'serving' in ready, ready
   path=root+'/run/derived/kernel.sock'
   if broken:
    proxy=subprocess.Popen([sys.executable, os.path.join(os.path.dirname(__file__),'break_proxy.py'),
        '--listen',root+'/proxy.sock','--upstream',path,'--mode','derived_'+only,'--protocol','3','--write-op','node.set'],
        stdout=err,stderr=err)
    path=root+'/proxy.sock'
    until=time.monotonic()+5
    while not listening(path):
     assert time.monotonic()<until, 'proxy did not start'
     time.sleep(.01)
   w=Wire(path)
   def check(ok, claim, evidence):
    assert ok, claim+': '+json.dumps(evidence)
    print('PASS '+claim+' '+json.dumps(evidence),flush=True)
   def status(job): return w.ok('job.status',{'job_id':job})
   def wait(job):
    until=time.monotonic()+10
    while time.monotonic()<until:
     s=status(job)
     if s.get('finished'): return s
     time.sleep(.01)
    raise AssertionError('job did not finish '+job)
   def target(graph='a'):
    snapshot=w.ok('graph.inspect',{'graph':graph})
    return {'fence':{'kind':'whole_graph','graph':graph,'session':snapshot['session'],'revision':snapshot['revision']}}
   def commit(graph='a', **payload):
    return w.ok('node.set',{'graph':graph,'target':target(graph),'id':'control','type':'fixture.control','payload':payload})
   def start(graph='a',**context):
    return w.ok('job.start',{'graph':graph,'target':target(graph),'context':context})
   def result(job,stale=False): return w.call('job.result',{'job_id':job,'allow_stale':stale})
   if only in (None,'eager'):
    hold=root+'/hold'
    Path(hold).write_text('hold')
    try:
     first=commit(hold_file=hold)['scheduled']; job=first['job_id']
     until=time.monotonic()+5
     while status(job)['state']!='running':
      assert time.monotonic()<until
      time.sleep(.01)
     cursor=w.ok('resync')['cursor']
     second_reply=commit(delay_ms=800);second=second_reply['scheduled']
     check(status(job)['state']=='obsolete','eager: old running job obsolete before second response',status(job))
     events=Wire(w.sock.getpeername())
     replay=events.ok('events.subscribe',{'after':cursor})
     seen=[]
     for _ in range(replay['replayed']):
      line=json.loads(events.file.readline());event=line.get('event',{})
      seen.append(event)
     receipt=next(e for e in seen if e.get('kind')=='receipt' and e.get('detail',{}).get('receipt_id')==second_reply['receipt_id'])
     obsolete=next(e for e in seen if e.get('kind')=='job.changed' and (e.get('job') or {}).get('job_id')==job and (e.get('job') or {}).get('state')=='obsolete')
     check(receipt['cause']==obsolete['cause'] and receipt['cause'] is not None,'eager: invalidation shares commit change set',{'receipt_cause':receipt['cause'],'job_cause':obsolete['cause']})
     events.close()
    finally:
     Path(hold).unlink(missing_ok=True)
    snapshots=0; fetched=0
    for _ in range(150):
     snap=w.ok('resync');snapshots+=1
     for row in snap['jobs']:
      assert 'current' not in row, row
      if row['state']=='succeeded':
       assert row['revision']==snap['graphs'][row['graph']]['revision'], row
       r=result(row['job_id']);assert r['ok'], row
       fetched+=1
     time.sleep(.01)
    check(fetched>0,'snapshot loop: every succeeded row is current and fetchable',{'snapshots':snapshots,'current_results_fetched':fetched})
    old=wait(job)
    refusal=result(job)
    check(refusal.get('error',{}).get('code')=='result_not_current','late result refuses current',refusal)
    check(old['late_result']['discarded'] and not result(job,True)['ok'],'late facts kept and late bytes released',old)
    done=wait(second['job_id'])
    check(done['state']=='succeeded' and result(second['job_id'])['ok'],'commit schedules binding and current result',done)
   if only in (None,'session'):
    commit(delay_ms=0); old=start()['job_id']; wait(old)
    before=w.ok('graph.inspect',{'graph':'a'})
    path=root+'/a.json'; w.ok('graph.save',{'graph':'a','path':path})
    w.ok('graph.close',{'graph':'a'})
    w.ok('graph.open',{'graph':'a','source':path,'durability':{'mode':'explicit_save'}})
    after=w.ok('graph.inspect',{'graph':'a'});new=start()['job_id']
    check(before['revision']==after['revision'] and before['session']!=after['session'],'replacement uses another session at same revision',after)
    check(status(old)['state']=='obsolete','session: close/open invalidates old job',status(old))
    check(old!=new,'session: replacement does not join old job',{'old':old,'new':new})
   if only in (None,'reload'):
    # A hot reload of a directory the app loaded (design §3.6) moves the
    # generation; a job bound to the old one is obsolete in that change set.
    commit(delay_ms=0); old=start()['job_id']; wait(old)
    events=Wire(root+'/run/derived/kernel.sock')
    events.ok('events.subscribe',{})
    code=root+'/run/derived/derived-code'
    os.makedirs(code+'/guides',exist_ok=True)
    with open(code+'/guides/.reload.md.tmp','w') as f: f.write('# Reload\nA guide added while the app serves.\n')
    os.replace(code+'/guides/.reload.md.tmp',code+'/guides/reload.md')
    seen=[]
    while not any(e.get('kind')=='registry.reloaded' for e in seen):
     seen.append(json.loads(events.file.readline()).get('event',{}))
    events.close()
    reloaded=next(e for e in seen if e.get('kind')=='registry.reloaded')
    changed=next((e for e in seen if e.get('kind')=='registry.changed'),{})
    obsolete=next((e for e in seen if e.get('kind')=='job.changed' and (e.get('job') or {}).get('job_id')==old),{})
    check(reloaded['detail']['outcome']=='reloaded' and status(old)['state']=='obsolete','reload: directory hot reload obsoletes the old job',status(old))
    check(obsolete.get('cause') is not None and obsolete.get('cause')==changed.get('cause'),'reload: invalidation shares the reload change set',{'registry_cause':changed.get('cause'),'job_cause':obsolete.get('cause')})
    new=start()['job_id']
    check(new!=old and wait(new)['state']=='succeeded','reload: a job at the new generation succeeds',status(new))
   if only in (None,'load'):
    # A directory loaded while the app serves reaches the derived worker as
    # one loaded at start does, and leaves it on unload (lattice §9.5):
    # first before any job, so the worker's first start must see it, then
    # again with the worker running, so its reload must.
    extension=root+'/loadedext'
    os.makedirs(extension,exist_ok=True)
    with open(extension+'/app.json','w') as f: f.write('{"name": "loadedext"}')
    def directories():
     commit(delay_ms=0); job=start()['job_id']; done=wait(job)
     check(done['state']=='succeeded','load: job succeeded',done)
     r=result(job); assert r.get('ok'), r; return r['result']['result']['directories']
    w.ok('kernel.load',{'path':extension})
    cold=directories()
    check('loadedext' in cold,'load: a directory loaded at run time reaches the derived worker',{'cold':cold})
    w.ok('kernel.unload',{'name':'loadedext'})
    unloaded=directories()
    check('loadedext' not in unloaded,'load: an unloaded directory leaves the derived worker',{'unloaded':unloaded})
    w.ok('kernel.load',{'path':extension})
    warm=directories()
    check('loadedext' in warm,'load: a directory loaded at run time reaches the derived worker',{'warm':warm})
   w.ok('kernel.stop');p.wait(timeout=15)
  finally:
   if proxy is not None: proxy.terminate();proxy.wait(timeout=10)
   if p.poll() is None: p.terminate();p.wait(timeout=15)
   err.close()

if __name__=='__main__':
 parser=argparse.ArgumentParser(description='Derived-work conformance: eager invalidation and session replacement.')
 parser.add_argument('--binary',required=True)
 parser.add_argument('--prove-red',action='store_true')
 parser.add_argument('--log-dir')
 args=parser.parse_args()
 for case, assertion in [('eager','eager: old running job obsolete before second response'),
                         ('session','session: close/open invalidates old job'),
                         ('reload','reload: directory hot reload obsoletes the old job'),
                         ('load','load: a directory loaded at run time reaches the derived worker')]:
  run(args.binary,case)
  # load has no break-proxy mode: its red is the pre-fix host itself, whose
  # worker never saw a run-time-loaded directory.
  if args.prove_red and case!='load':
   try: run(args.binary,case,True)
   except AssertionError as error:
    if assertion not in str(error): raise
    evidence='RED '+case+' failed its own assertion: '+str(error)
    print(evidence,flush=True)
    if args.log_dir:
     os.makedirs(args.log_dir,exist_ok=True)
     Path(args.log_dir,case+'.out').write_text(evidence+'\n')
   else: raise AssertionError('break proxy did not fail '+case)
