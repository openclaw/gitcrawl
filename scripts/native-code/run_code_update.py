#!/usr/bin/env python3
"""Official-main immutable code producer; existing native handoff lifecycle."""
from upstream import SourceCache
import argparse,fcntl,json,os,plistlib,select,signal,subprocess,sys,time,hashlib,uuid
from pathlib import Path
from contextlib import contextmanager
from tempfile import mkstemp

def digest(path): return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def atomic(path,value):
 path=Path(path);tmp=path.with_name(path.name+'.tmp-'+uuid.uuid4().hex)
 with open(tmp,'x',encoding='utf8') as f:
  os.chmod(tmp,0o600);json.dump(value,f,sort_keys=True);f.write('\n');f.flush();os.fsync(f.fileno())
 os.replace(tmp,path)
 fd=os.open(path.parent,os.O_RDONLY)
 try:os.fsync(fd)
 finally:os.close(fd)
def remove_gate_file(path):
 # Cleanup cannot change the outcome of a completed native transaction.
 try:os.unlink(path)
 except FileNotFoundError:pass
 except OSError as e:print(f'commit gate cleanup warning: {e}',file=sys.stderr)

@contextmanager
def commit_gate(path, content_digest):
 # The child treats the first readable gate as authoritative. Link, never replace:
 # the final name must first appear complete and must belong to this publication.
 fd,tmp=mkstemp(dir=path.parent,prefix='.'+path.name+'-')
 try:
  with os.fdopen(fd,'w',encoding='ascii') as f:
   f.write(content_digest);f.flush();os.fsync(f.fileno())
  os.link(tmp,path)
  try:yield
  finally:remove_gate_file(path)
 finally:remove_gate_file(tmp)

def command(argv,timeout=20):return subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,timeout=timeout)

def native_grant_window(db,now,required,prepared=None):
 import sqlite3
 from datetime import datetime
 path=Path(db).resolve(strict=True)
 before=path.stat()
 with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.5) as c:
  c.execute('pragma query_only=on')
  row=c.execute("select value from analytics_collection_state where name='org_watch_public_v1:openclaw'").fetchone()
 if not row or not os.path.samestat(before,path.stat()):return False
 try:
  g=json.loads(row[0]);start=datetime.fromisoformat(g['observed_at'].replace('Z','+00:00')).timestamp();end=datetime.fromisoformat(g['expires_at'].replace('Z','+00:00')).timestamp()
  if prepared is not None and (prepared.get('source_device')!=str(before.st_dev) or prepared.get('source_inode')!=str(before.st_ino) or prepared.get('org_manifest_grant_generation')!=g.get('generation') or prepared.get('org_manifest_grant_expires_at')!=g['expires_at']):return False
  return isinstance(g.get('generation'),str) and g['generation'].isdecimal() and int(g['generation'])>0 and g['schema']=='gitcrawl.org-public-grants.v1' and g['org_login']=='openclaw' and g['org_id']=='252820863' and g['complete'] is True and 0<end-start<=300 and start<=now and end-now>=required and any(r.get('github_repo_id')=='1103012935' and r.get('full_name')=='openclaw/openclaw' and r.get('visibility')=='public' for r in g['repositories'])
 except (KeyError,TypeError,ValueError):return False

class Lifecycle:
 def __init__(self,a,run=command):
  self.a=a;self.run=run;self.state=Path(a.state_dir);self.state.mkdir(parents=True,exist_ok=True,mode=0o700)
  self.journal=self.state/'handoff.json';self.target=f'gui/{os.getuid()}/{a.label}'
 def verify_collector(self,expected=None):
  pinned=getattr(self.a,'collector_binary_sha256',None)
  if getattr(self.a,'org_manifest',False) and not pinned:raise RuntimeError('org manifest requires a pinned collector artifact')
  if expected is not None and expected!=pinned:raise RuntimeError('original collector pin differs; hold recovery')
  if pinned:
   if digest(self.a.job_plist)!=self.a.plist_sha256:raise RuntimeError('collector plist changed; hold recovery')
   spec=plistlib.loads(Path(self.a.job_plist).read_bytes());argv=spec.get('ProgramArguments',[]);program=spec.get('Program',argv[0] if argv else None)
   if not argv or argv[0]!=self.a.collector_binary or program!=self.a.collector_binary or spec.get('Label')!=self.a.label:raise RuntimeError('registered collector path changed; hold recovery')
   if digest(program)!=pinned:raise RuntimeError('collector artifact changed; hold recovery')
 def verify(self):
  self.verify_collector()
  for path,want in [(self.a.binary,self.a.binary_sha256),(self.a.job_plist,self.a.plist_sha256),(self.a.config,self.a.config_sha256)]:
   if digest(path)!=want:raise RuntimeError('pinned producer/job/config changed: '+path)
  spec=plistlib.loads(Path(self.a.job_plist).read_bytes())
  if spec.get('Label')!=self.a.label:raise RuntimeError('job label mismatch')
  args=spec.get('ProgramArguments',[])
  if not args or args[0]!=self.a.collector_binary or 'analytics' not in args or '--watch' not in args or self.a.config not in args:raise RuntimeError('unexpected analytics job')
 def loaded(self):return self.run(['launchctl','print',self.target]).returncode==0
 def restore(self,record):
  # A prior disabled/unloaded job is never enabled by this controller.
  if getattr(self.a,'org_manifest',False) and record.get('collector_binary_sha256')!=getattr(self.a,'collector_binary_sha256',None):raise RuntimeError('handoff collector pin missing or changed; hold recovery')
  if record['was_loaded']:
   self.verify_collector(record.get('collector_binary_sha256'))
   if digest(self.a.job_plist)!=record['plist_sha256'] or digest(self.a.config)!=record['config_sha256']:raise RuntimeError('original job/config changed during handoff; restoration requires owner review')
   if not self.loaded():
    self.verify_collector(record.get('collector_binary_sha256'))
    result=self.run(['launchctl','bootstrap',f'gui/{os.getuid()}',self.a.job_plist])
    if result.returncode and not self.loaded():raise RuntimeError('original analytics bootstrap failed')
   if not self.loaded():raise RuntimeError('original analytics job not loaded after restoration')
  record['restored_at']=time.time();record['phase']='restored';atomic(self.state/'last-handoff.json',record)
  if self.journal.exists():self.journal.unlink()
 def recover(self):
  if not self.journal.exists():return False
  record=json.loads(self.journal.read_text());self.restore(record);atomic(self.state/'last-result.json',{'status':'interrupted_handoff_restored','index_committed':'unknown','previous':record});return True
 def update(self):
  if self.recover():return
  self.verify()
  deferred=self.state/'last-code-deferred.json'
  if getattr(self.a,'org_manifest',False) and deferred.is_file():
   prior=json.loads(deferred.read_bytes())
   deadline=prior.get('org_manifest_retry_at')
   if deadline:
    from datetime import datetime,timezone
    if datetime.now(timezone.utc)<datetime.fromisoformat(deadline.replace('Z','+00:00')):
     print(json.dumps({'phase':'deferred','archive_mutated':False,'org_manifest_retry_at':deadline}));return
  runid=uuid.uuid4().hex;gate=self.state/(runid+'.gate');record=None;child=None
  if getattr(self.a,'org_manifest',False):
   # Wait with the ordinary census writer still running. A late scan cannot
   # trade reader eligibility for a newer file snapshot.
   horizon=self.a.write_seconds+20+75
   deadline=time.monotonic()+180
   while not native_grant_window(self.a.db,time.time(),horizon+10):
    if time.monotonic()>=deadline or not self.loaded():
     result={'phase':'deferred','archive_mutated':False,'org_manifest_deferred':'awaiting ordinary public grant renewal'}
     atomic(self.state/'last-code-deferred.json',result);atomic(self.state/'last-result.json',result);print(json.dumps(result));return
    time.sleep(2)
  captured=None
  env=dict(os.environ,GIT_OPTIONAL_LOCKS='0',GIT_NO_LAZY_FETCH='1',GIT_TERMINAL_PROMPT='0',GOMAXPROCS='2')
  argv=[self.a.binary,'--db',self.a.db,'--commit-gate',str(gate)]
  try:
   if getattr(self.a,'org_manifest',False):argv.append('--org-manifest')
   captured,proof=SourceCache(self.state,self.a.source).capture(runid)
   argv += ['--source',captured['git_dir'],'--commit',captured['commit'],'--upstream-receipt',str(proof),'--write-timeout',f'{self.a.write_seconds}s']
   if getattr(self.a,'org_manifest',False):
    import plistlib
    raw=Path(self.a.job_plist).read_bytes()
    if hashlib.sha256(raw).hexdigest()!=self.a.plist_sha256:raise RuntimeError('collector source binding changed')
    authority=plistlib.loads(raw)['ProgramArguments']
    helper=authority[authority.index('--github-token-command')+1]
    if not Path(helper).is_absolute() or Path(helper).name!='with-token' or not Path(helper).is_file():raise RuntimeError('managed GitHub head helper unavailable')
    argv+=['--head-helper',helper]
   child=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=env)
   if not select.select([child.stdout],[],[],95)[0]:raise RuntimeError('native prepare timed out')
   line=child.stdout.readline()
   if not line:
    _,err=child.communicate(timeout=5);raise RuntimeError('native prepare failed: '+err[-2000:])
   prepared=json.loads(line)
   if prepared.get('git_sha')!=captured['commit'] or (prepared.get('tracked_dirty') is not False and not (prepared.get('phase')=='deferred' and prepared.get('source_scanned') is False and prepared.get('archive_mutated') is False)) or prepared.get('source_root')!=captured['git_dir'] or prepared.get('upstream',{}).get('receipt_sha256')!=digest(proof):raise RuntimeError('prepared upstream binding mismatch')
   if prepared.get('phase')=='deferred':
    out,err=child.communicate(timeout=5)
    if child.returncode or prepared.get('archive_mutated') is not False:raise RuntimeError('uncertain native deferred publication')
    atomic(self.state/(runid+'-deferred.json'),prepared);atomic(self.state/'last-code-deferred.json',prepared);atomic(self.state/'last-result.json',prepared);print(json.dumps(prepared));return
   if prepared.get('phase')=='unchanged':
    out,err=child.communicate(timeout=5)
    if child.returncode:raise RuntimeError('native no-op failed: '+err[-1000:])
    atomic(self.state/(runid+'-code-result.json'),prepared);atomic(self.state/'last-code-result.json',prepared);atomic(self.state/'last-result.json',prepared);print(json.dumps(prepared));return
   if prepared.get('phase')!='prepared':raise RuntimeError('unexpected native producer phase')
   self.verify();was_loaded=self.loaded()
   def defer_prepared(why):
    nonlocal record
    child.terminate();child.communicate(timeout=5)
    result=dict(prepared,phase='deferred',archive_mutated=False,org_manifest_current=False,org_manifest_deferred=why)
    atomic(self.state/(runid+'-deferred.json'),result);atomic(self.state/'last-code-deferred.json',result)
    if record is not None:self.restore(record);record=None
    atomic(self.state/'last-result.json',result);print(json.dumps(result))
   if getattr(self.a,'org_manifest',False) and not native_grant_window(self.a.db,time.time(),horizon,prepared):
    defer_prepared('prepared source grant changed or renewal is due');return
   record={'collector_binary_sha256':getattr(self.a,'collector_binary_sha256',None),'phase':'settling','was_loaded':was_loaded,'plist_sha256':self.a.plist_sha256,'config_sha256':self.a.config_sha256,'prepared':prepared,'started_at':time.time()};atomic(self.journal,record)
   settle_end=time.monotonic()+20
   if was_loaded:
    result=self.run(['launchctl','bootout',self.target],timeout=max(.1,settle_end-time.monotonic()))
    if result.returncode:raise RuntimeError('ordinary analytics settlement failed')
   # Wait for graceful native exit; never steal/delete the existing lock.
   until=settle_end
   while True:
    with open(Path(self.a.db).parent/'runner.lock','rb') as probe:
     try:fcntl.flock(probe,fcntl.LOCK_EX|fcntl.LOCK_NB);break
     except BlockingIOError:
      if time.monotonic()>=until:raise RuntimeError('native owner did not settle within20s')
      time.sleep(.1)
   # Child checks source identity and takes the original runner.lock itself.
   if getattr(self.a,'org_manifest',False) and (time.monotonic()>=settle_end or not native_grant_window(self.a.db,time.time(),self.a.write_seconds+75,prepared)):
    defer_prepared('publication lease changed during source settlement');return
   with commit_gate(gate,prepared['content_digest']):
    out,err=child.communicate(timeout=self.a.write_seconds+20)
   if child.returncode:raise RuntimeError('native atomic commit failed: '+err[-2000:])
   lines=[x for x in out.splitlines() if x.strip()]
   if not lines:raise RuntimeError('native commit receipt missing')
   result=json.loads(lines[-1])
   if result.get('phase')=='deferred' and result.get('archive_mutated') is False:
    atomic(self.state/(runid+'-deferred.json'),result);atomic(self.state/'last-code-deferred.json',result);record['phase']='deferred';atomic(self.journal,record);self.restore(record);record=None;atomic(self.state/'last-result.json',result);print(json.dumps(result));return
   if result.get('phase')!='committed':raise RuntimeError('native commit receipt invalid')
   atomic(self.state/(runid+'-commit.json'),result);atomic(self.state/'last-code-result.json',result);record['commit_receipt']=runid+'-commit.json';record['phase']='committed';atomic(self.journal,record)
   self.restore(record);record=None;atomic(self.state/'last-result.json',result);print(json.dumps(result))
  except BaseException as e:
   atomic(self.state/'last-failure.json',{'at':time.time(),'error':str(e),'phase':record['phase'] if record else 'prepare','run_id':runid,'upstream':captured})
   raise
  finally:
   if child is not None:
    try:
     if child.poll() is None:
      child.terminate()
      try:child.wait(timeout=5)
      except subprocess.TimeoutExpired:child.kill();child.wait(timeout=5)
    finally:
     child.stdout.close()
     child.stderr.close()
   if record is not None:self.restore(record)

def main():
 p=argparse.ArgumentParser()
 for name in ['binary','binary-sha256','db','source','state-dir','job-plist','plist-sha256','config','config-sha256','collector-binary'] :p.add_argument('--'+name,required=True)
 p.add_argument('--collector-binary-sha256');p.add_argument('--org-manifest',action='store_true');p.add_argument('--label',default='com.hrudolph.gitcrawl-analytics');p.add_argument('--write-seconds',type=int,default=90);a=p.parse_args()
 if not 1<=a.write_seconds<=120:raise SystemExit('write deadline must be1..120s')
 os.umask(0o077);control=Lifecycle(a);lock=open(control.state/'controller.lock','a');os.chmod(control.state/'controller.lock',0o600)
 try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 except BlockingIOError:return
 def stop(sig,frame):raise KeyboardInterrupt('controller interrupted')
 signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
 control.update()
if __name__=='__main__':main()
