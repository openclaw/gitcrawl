from contextlib import closing
import copy
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import archive_handoff
import maintain
import retained_cap as cap
import retention


class Fixture:
    """Only disposable native files and a fake CLI. No processor or provider."""
    def __init__(self, temp):
        self.base = Path(temp).resolve(); self.db = self.base/'native.db'
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executescript('pragma user_version=16; create table repositories(id, full_name, github_repo_id);'
                             "insert into repositories values(1,'openclaw/openclaw','42');"
                             'create table thread_exclusions(repository,number,kind,original_thread_id,github_id);')
        self.config = {'db': str(self.db), 'state_dir': str(self.base), 'handoff_state': str(self.base),
                       'broker': ['fixture', 'node', 'platform/native-embedding-cli.mjs'], 'combined_invocation':['combined']}
        self.c = maintain.Cycle(self.config); self.calls = []; self.rows = {}; self.requests = {}; self.mode = None
        self.policy = retention.encoded({'format':'gitcrawl.embedding.exclusions.v1','dataset':'gitcrawl/history/threads',
                                        'excluded_thread_ids':[]})
        self.ident = dict(availability_sha256='a'*64, source_commit=cap.SOURCE, **retention.archive_identity(self.c),
                          owner_exclusions_sha256=retention.digest(b'[]'),consumer_exclusions_sha256=retention.digest(self.policy))
        self.items = [self.packet(i, 24 if i == 7 else 1, ready=i in (2, 3, 4, 7, 9)) for i in range(16)]
        self.items[2].pop('submit'); self.rows[self.items[3]['sha256']]['excluded'] = 1
        self.rows[self.items[4]['sha256']]['source'] = {**self.ident, 'device':'former device'}
        self.rows[self.items[9]['sha256']]['leased'] = 1
        self.pending = self.packet(100, 60, ready=False); self.d = self.items[7]['sha256']; self.pd = self.pending['sha256']
        self.c.state = {'retained':self.items, 'pending':self.pending}; self.c.checkpoint(); self.c.statepath.chmod(0o600)
        self.configure(self.c)

    def packet(self, i, count, ready):
        nonce = '%032x' % i; name = nonce + '-request.json'; tasks = []
        for j in range(count):
            text = 'native Ω & <sample> '+str(j); b = text.encode(); pos = str(i*1000+j+1)
            task = dict(task_id='', input=text, input_sha256=retention.digest(b), native_content_hash=retention.digest(
                b'embedding:v5:max_runes=6000:max_bytes=7000:title_original:text-embedding-3-small\n'+b),
                thread_binding=dict(thread_id=pos,github_id='node-'+pos,number=int(pos),kind='issue'),
                clock_binding=dict(observation_sequence='-3',evidence_observation_sequence='0',evidence_source_updated_at='',
                                   updated_at_gh=None,updated_at='2026-12-02T01:00:00Z'),
                input_bytes=len(b),input_runes=len(text),text_truncated=False,original_text_runes=len(text))
            task['task_id'] = retention.digest(cap.go_json(dict(RequestID=nonce,Source=self.ident,Task=task))); tasks.append(task)
        q = dict(format='gitcrawl.embedding.request.v1', request_id=nonce, created_at='2026-12-02T09:00:00Z',
                 repository='openclaw/openclaw',model=cap.MODEL,dimensions=1536,basis='title_original',native_hash_version='embedding:v5',
                 scope=dict(include_closed=False,max_tasks=2000,max_packet_bytes=cap.REQUEST,max_input_runes=6000,max_input_bytes=7000),
                 source_binding=self.ident,tasks=tasks)
        raw = cap.go_json(q)+b'\n'; d = retention.digest(raw); f = self.base/name; f.write_bytes(raw); f.chmod(0o600)
        sub = dict(format=cap.FORMAT,request_sha256=d,status='submitted',model=cap.MODEL,dimensions=1536,tasks=count)
        ex = dict(request_path=str(f),request_bytes=len(raw),request_sha256=d,task_cap=2000,tasks=count,model=cap.MODEL,dimensions=1536)
        self.rows[d] = dict(d=d,envelope=d,tasks=count,ready=count if ready else 0,leased=0,excluded=0,source=self.ident,epoch='12.000000:123')
        self.requests[d] = q
        return dict(request=name,sha256=d,submit=sub,export=ex)

    def configure(self,c):
        c.cap_scope = lambda:'a'*64; c.cap_call = self.io; c.call = self.forbid; c.new_packet = self.forbid; c.broker = self.forbid
        c.policy_refresh = lambda: retention.digest(self.policy); c.policy.write_bytes(self.policy)
        c.validate_pending = lambda _: (_ for _ in ()).throw(RuntimeError('stale native identity/clock task'))
        c.record_for = lambda _: (None,None)
        # Production main starts with umask 077. Keep isolated tests deterministic.
        original = c.checkpoint
        def checkpoint():
            original(); c.statepath.chmod(0o600)
        c.checkpoint = checkpoint
        return c

    def restart(self):
        return self.configure(maintain.Cycle(self.config))

    def forbid(self,*a,**k):
        raise AssertionError('unexpected broker/submit/export/native operation: '+str(a[:1])[:80])

    def result(self, d):
        q = self.requests[d]; n = len(q['tasks'])
        return dict(format=cap.FORMAT,request_sha256=d,status='complete',model=cap.MODEL,dimensions=1536,
                    tasks=n,ready=n,pending=0,failed=0,results=[dict(task_id=t['task_id'],input_sha256=t['input_sha256'],
                    vector=[1]+[0]*1535) for t in q['tasks']])

    def io(self, argv, data, limit):
        if '--input-type=module' in argv and data == cap.STATUS:
            ds = argv[argv.index('-')+1:]; assert data == cap.STATUS and 1 <= len(ds) <= 17 and limit <= cap.M
            self.calls.append(('metadata',tuple(ds))); return retention.encoded([self.rows[d] for d in ds if d in self.rows])
        if argv[-1] == 'exclusions':
            self.calls.append(('policy',None)); assert not data; return self.policy
        if argv[-1] == 'result':
            d = retention.digest(data); self.calls.append(('result',d)); assert self.rows[d]['ready'] and limit <= cap.RESPONSE
            r = self.result(d)
            if self.mode == 'bad_result': r['results'][0]['input_sha256'] = 'x'*64
            if self.mode == 'policy_race': self.policy = self.policy.replace(b'[]', b'["7001"]')
            if self.mode == 'native_race':
                with closing(sqlite3.connect(self.db)) as db, db:
                    db.execute("insert into thread_exclusions values('openclaw/openclaw',7001,'issue',7001,'node-7001')")
            return json.dumps(r).encode()+b'\n'
        if '--input-type=module' in argv and data==cap.RELEASE:
            pd,d,epoch,target_epoch,count=argv[-5:]; assert pd==self.pd and pd in self.rows and self.rows[pd]['epoch']==epoch and self.rows[pd]['tasks']==int(count)
            self.calls.append(('release',d))
            if d in self.rows and self.rows[d]['epoch']!=target_epoch:raise cap.Wait('changed target epoch')
            if self.mode == 'lease': raise cap.Wait('native_request_inflight')
            removed = self.rows.pop(d,None) is not None
            if self.mode=='purge':self.rows.pop(self.pd,None)
            if self.mode == 'crash_release': raise KeyboardInterrupt('processor committed release')
            return retention.encoded(dict(status='released',request_sha256='x' if self.mode=='bad_release' else d,removed=int(removed)))
        self.forbid(argv)


class CapTests(unittest.TestCase):
    def make(self):
        td = tempfile.TemporaryDirectory(); self.addCleanup(td.cleanup); return Fixture(td.name)

    def test_live_cap_exactly_one_complete_unlocal_24_vs_queued_60(self):
        f = self.make(); other = copy.deepcopy([e for e in f.items if e['sha256'] != f.d]); old = copy.deepcopy(f.pending)
        result = f.c.run(); self.assertEqual(result['status'], 'replacement_pending', result)
        self.assertEqual(result['retained_archive']['request_sha256'], f.d)
        self.assertEqual(f.c.state['retained'], [*other,old]); self.assertNotIn('pending',f.c.state)
        self.assertEqual([op for op in f.calls if op[0] in ('result','release')], [('result',f.d),('release',f.d)])
        arc = f.base/'completed-broker-archive'; self.assertEqual([p.name for p in arc.iterdir()], [f.d]); folder=arc/f.d
        self.assertIn('not a native publication',json.loads(next(folder.glob('manifest-*.json')).read_bytes())['disposition'])
        self.assertEqual(retention.digest((folder/'retirement-receipt.json').read_bytes()), result['retained_archive']['retirement_receipt_sha256'])
        self.assertFalse((f.base/f.items[-1]['request']).is_symlink()); self.assertEqual(f.rows[f.pd]['ready'],0)
        self.assertEqual(len(f.c.state['retained']),16)

    def test_no_complete_successor_missing_or_no_durable_submit(self):
        for reason in ('pending','lease','excluded','missing','misbound','unsubmitted','wrong_archive','changed_scope'):
            with self.subTest(reason=reason):
                f=self.make(); r=f.rows[f.d]; p=f.rows[f.pd]
                if reason=='pending':r['ready']=0
                if reason=='lease':r['leased']=1
                if reason=='excluded':r['excluded']=1
                if reason=='missing':f.rows.pop(f.pd)
                if reason=='misbound':p['envelope']='0'*64
                if reason=='unsubmitted':f.pending.pop('submit');f.c.checkpoint()
                if reason=='wrong_archive':r['source']={**r['source'],'inode':'former'}
                if reason=='changed_scope':r['source']={**r['source'],'availability_sha256':'0'*64}
                self.assertEqual(f.c.run()['status'],'waiting_retained_cap');self.assertFalse(any(op[0] in ('result','release') for op in f.calls))
                self.assertEqual(len(f.items),16)

    def test_exclusion_and_binding_rechecked_before_persistence(self):
        for mode in ('policy_race','native_race','bad_result'):
            with self.subTest(mode=mode):
                f=self.make(); f.mode=mode; self.assertEqual(f.c.run()['status'],'waiting_retained_cap'); self.assertEqual(len(f.items),16)
                self.assertFalse((f.base/(f.d+'-result.json')).exists());self.assertFalse(any(op[0]=='release' for op in f.calls))

    def test_ack_mismatch_and_lease_keep_intent_and_no_second_fetch(self):
        for mode in ('bad_release','lease','crash_release'):
            with self.subTest(mode=mode):
                f=self.make(); f.mode=mode
                if mode=='crash_release':
                    with self.assertRaises(KeyboardInterrupt):f.c.run()
                else:self.assertEqual(f.c.run()['status'],'waiting_retained_cap')
                disk=json.loads(f.c.statepath.read_bytes());self.assertEqual(disk['retained'][7]['archive_handoff']['stage'],'release_intent')
                f.mode=None; c=f.restart(); actual=c.run(); self.assertEqual(actual['status'],'cap_slot_recovered',actual)
                self.assertEqual(len(c.state['retained']),15);self.assertEqual(f.calls.count(('result',f.d)),1)
                self.assertEqual(c.state['pending'],f.pending)

    def test_mixed_or_unknown_intent_never_batch_resumes(self):
        f=self.make();f.items[1]['retirement']={};f.items[3]['archive_handoff']={};f.c.checkpoint()
        self.assertEqual(f.c.run()['status'],'waiting_retained_cap');self.assertEqual(f.calls,[])

    def test_local_missing_shared_file_and_rotation(self):
        for reason in ('missing','group','hardlink','symlink','shared','orphan'):
            with self.subTest(reason=reason):
                f=self.make();e=f.items[7]; name=f.base/e['request'];result=f.base/(f.d+'-result.json')
                if reason=='missing': name.unlink()
                if reason=='group': name.chmod(0o640)
                if reason=='hardlink': os.link(name,f.base/'shared')
                if reason=='symlink': name.rename(f.base/'shared'); name.symlink_to(f.base/'shared')
                if reason=='shared': f.items[5]['result']=e['request'];f.c.checkpoint()
                if reason=='orphan': result.write_bytes(b'foreign');result.chmod(0o600)
                self.assertEqual(f.c.run()['status'],'waiting_retained_cap')
                self.assertFalse(any(op[0]=='release' for op in f.calls));self.assertEqual(len(f.items),16)
                f.rows[f.items[0]['sha256']]['ready']=1
                actual=f.restart().run();self.assertEqual(actual['status'],'replacement_pending',actual)
                self.assertEqual(actual['retained_archive']['request_sha256'],f.items[0]['sha256'])

    def test_local_working_or_archive_crashes_resume_same_target(self):
        for point in ('result','manifest','intent','released','receipt','unlink','removed'):
            with self.subTest(point=point):
                f=self.make();e=f.items[7]; original=f.c.checkpoint; immutable=retention.immutable_bytes;unlink=Path.unlink
                def checkpoint():
                    if point=='intent' and e.get('archive_handoff',{}).get('stage')=='release_intent':raise KeyboardInterrupt()
                    if point=='released' and e.get('archive_handoff',{}).get('stage')=='released':raise KeyboardInterrupt()
                    if point=='removed' and e not in f.items:raise KeyboardInterrupt()
                    original()
                def create(path,raw):
                    d=immutable(path,raw)
                    if (point=='result' and path.name==f.d+'-result.json' or point=='manifest' and path.name.startswith('manifest-')
                        or point=='receipt' and path.name=='retirement-receipt.json'):raise KeyboardInterrupt()
                    return d
                def delete(path,*a,**kw):
                    if point=='unlink' and path.name==f.d+'-result.json':raise KeyboardInterrupt()
                    return unlink(path,*a,**kw)
                f.c.checkpoint=checkpoint
                with patch.object(retention,'immutable_bytes',create),patch.object(Path,'unlink',delete):
                    with self.assertRaises(KeyboardInterrupt):f.c.run()
                f.rows[f.items[0]['sha256']]['ready']=1
                c=f.restart();actual=c.run();self.assertEqual(actual['status'],'cap_slot_recovered',actual)
                self.assertEqual(len(c.state['retained']),15);self.assertEqual(actual['retained_archive']['request_sha256'],f.d)
                self.assertTrue(all(op[1]==f.d for op in f.calls if op[0] in ('release','result')))

    def test_policy_and_preimport_use_same_slot_gate(self):
        for stage in ('policy', 'import'):
            with self.subTest(stage=stage):
                f=self.make(); c=f.c
                if stage=='policy':
                    f.policy=f.policy.replace(b'[]', b'["987654321"]');c.policy.write_bytes(f.policy)
                else:
                    c.validate_pending=lambda _:None;c.controller_idle=lambda:True;c.source_ready=lambda:True
                    c.verify_import=lambda *_:False
                    c.retirement_scope=lambda:self.fail('read unselected retained bytes at cap')
                    f.pending['inspect']={};c.checkpoint()
                    c.broker=lambda mode,raw:f.result(f.pd) if mode=='result' and retention.digest(raw)==f.pd else f.forbid(mode)
                    (f.base/'last-failure.json').write_text('{"phase":"prepare"}')
                    def native(argv, **kw):
                        if argv[0]=='combined':raise RuntimeError('stale native identity/clock task')
                        f.forbid(argv)
                    c.call=native
                actual=c.run();self.assertEqual(actual['status'],'replacement_pending',actual)
                self.assertEqual(actual['retained_archive']['request_sha256'],f.d)
                self.assertEqual(f.items[-1]['sha256'],f.pd);self.assertEqual(len(f.items),16)
                self.assertEqual(f.items[-1].get('invalidated'), 'consumer_policy_changed' if stage=='policy' else None)
                self.assertEqual(f.calls.count(('result',f.d)),1); self.assertEqual(f.calls.count(('release',f.d)),1)

    def test_replay_rechecks_archived_receipts_aliases_and_permissions(self):
        for change in ('successor','working','private','old_receipt','archive','policy','manifest','link'):
            with self.subTest(change=change):
                f=self.make(); f.mode='lease';self.assertEqual(f.c.run()['status'],'waiting_retained_cap'); f.mode=None
                folder=f.base/'completed-broker-archive'/f.d; before=len(f.calls); c=f.restart()
                if change=='successor':f.rows.pop(f.pd)
                if change=='working':(f.base/f.items[7]['request']).write_bytes(b'changed')
                if change=='private':(folder/'request.json').chmod(0o640)
                if change=='old_receipt':(f.base/(f.d+'-retirement-receipt.json')).write_text('{}')
                if change=='archive':(folder/'result.json').write_bytes(b'changed')
                if change=='policy':f.policy=f.policy.replace(b'[]',b'["7001"]')
                if change=='manifest':c.state['retained'][7]['archive_handoff']['manifest']=str(f.base/'outside');c.checkpoint()
                if change=='link':os.link(folder/'bindings.json',f.base/'foreign')
                result=c.run();self.assertEqual(result['status'],'waiting_retained_cap',result)
                self.assertFalse(any(op[0] in ('release','result') for op in f.calls[before:]));self.assertEqual(len(c.state['retained']),16)

    def test_failure_never_publishes_stale_or_oversized_work(self):
        f=self.make(); q=f.requests[f.d]; r=f.result(f.d)
        for k,v in [('dimensions',1),('pending',True),('failed',1),('ready',23),('request_sha256',f.pd),('status','pending')]:
            with self.subTest(k=k),self.assertRaises(cap.Wait):cap.validate_result(retention.encoded({**r,k:v}),q,f.d)
        for vector in ([],[0]*1536,[True]*1536,[1]*1535):
            invalid=copy.deepcopy(r);invalid['results'][0]['vector']=vector
            with self.assertRaises(cap.Wait):cap.validate_result(retention.encoded(invalid),q,f.d)
        bad=copy.deepcopy(r);bad['results'][0]=bad['results'][1]
        with self.assertRaises(cap.Wait):cap.validate_result(retention.encoded(bad),q,f.d)
        name=f.base/f.items[7]['request']
        with name.open('ab') as out:out.truncate(cap.REQUEST+1)
        self.assertEqual(f.c.run()['status'],'waiting_retained_cap'); self.assertFalse(any(x[0]=='result' for x in f.calls))

    def test_current_availability_not_agreement_between_two_old_snapshots(self):
        f=self.make();f.c.cap_scope=lambda:'b'*64
        with patch.object(cap,'read',wraps=cap.read) as reads:
            result=f.c.run();self.assertEqual(result['status'],'waiting_retained_cap')
            self.assertNotIn(f.base/f.items[7]['request'],[x.args[0] for x in reads.call_args_list]);self.assertFalse(any(x[0]=='result' for x in f.calls))
        binary=f.base/'synthetic-exporter';binary.write_bytes(b'not an executable');f.c.c.update(binary=str(binary),binary_sha256=retention.digest(binary.read_bytes()))
        for mode,n,complete,ok in [('full-native',0,True,True),('available-subset',1,False,False),('full-native',0,False,False)]:
            def native(argv,raw,cap_bytes):
                self.assertEqual(argv,[str(binary),'scope-status','--db',str(f.db)]);self.assertFalse(raw)
                return retention.encoded(dict(ready=True,mode=mode,provider_complete=complete,unavailable=n))
            f.c.cap_call=native
            if ok:self.assertRegex(cap.scope(f.c),'^[0-9a-f]{64}$')
            else:
                with self.assertRaises(cap.Wait):cap.scope(f.c)

    def test_purge_during_release_and_recreated_target_or_successor(self):
        for change in ('purge','target','successor'):
            f=self.make();live=copy.deepcopy(f.rows[f.d]);f.mode='purge' if change=='purge' else None;original=f.c.checkpoint
            def checkpoint():
                original()
                if f.items[7].get('archive_handoff',{}).get('stage')=='released' and change!='purge':raise KeyboardInterrupt()
            f.c.checkpoint=checkpoint
            if change=='purge':self.assertEqual(f.c.run()['status'],'waiting_retained_cap')
            else:
                with self.assertRaises(KeyboardInterrupt):f.c.run()
                if change=='target':f.rows[f.d]=live
                else:f.rows[f.pd]['epoch']='13.123456'
            c=f.restart();self.assertEqual(c.run()['status'],'waiting_retained_cap');self.assertEqual(len(c.state['retained']),16)
            self.assertTrue((f.base/f.items[7]['request']).exists());self.assertEqual(f.calls.count(('release',f.d)),1)

    def test_ordinary_working_paths_reject_shared_names_before_replace_or_release(self):
        f=self.make();c=f.c;name=f.pd+'-result.json';f.items[0]['result']=name.upper(); c.checkpoint()
        c.validate_pending=lambda _:None; f.pending['inspect']={};c.checkpoint();c.broker=lambda *_:f.result(f.pd)
        with self.assertRaisesRegex(RuntimeError,'shared working'):c.run()
        self.assertFalse((f.base/name).exists());self.assertEqual(f.calls,[])
        g=self.make();entry=g.items[7];g.mode='lease';self.assertEqual(g.c.run()['status'],'waiting_retained_cap')
        # Even the older below-cap resume helper independently guards aliases.
        g.c.state['retained'].pop(0);g.c.state['pending']['result']=entry['request'].upper();g.mode=None
        with self.assertRaisesRegex(RuntimeError,'shared working'):archive_handoff.resume(g.c)
        self.assertTrue((g.base/entry['request']).is_file())

    def test_crash_at_atomic_no_replace_install_leaves_one_link(self):
        f=self.make();fn=retention.install_exclusive; name=f.base/(f.d+'-result.json')
        def crash(src,dest):
            fn(src,dest)
            if dest==name:raise KeyboardInterrupt()
        with patch.object(retention,'install_exclusive',crash):
            with self.assertRaises(KeyboardInterrupt):f.c.run()
        self.assertEqual(name.stat().st_nlink,1);self.assertEqual(f.restart().run()['status'],'cap_slot_recovered')

    def test_metadata_avoids_jsonb_conversion_of_nul_in_an_unrelated_input(self):
        # SQL returns only the bounded stock header; PostgreSQL never casts
        # arbitrary task input to JSON/JSONB. Exercise the actual module's parse
        # path in Node with a private, synthetic in-process database stand-in.
        f=self.make();p=f.base/'platform';p.mkdir(); raw=cap.go_json({**f.requests[f.d],'tasks':[{'input':'x\x00y'}]}).decode()
        self.assertIn(r'\u0000',raw);header=raw.split(',"tasks":',1)[0]
        rows=[{'d':f.d,'header':header},{'d':f.pd,'header':None}]
        js="export function database(){const c={async query(s){if(s.includes('current_user'))return {rows:[{u:'cm_processor'}]};if(s.includes('count(v.hash)')){if(s.includes('::jsonb')||!s.includes('strpos(n.raw_request'))throw Error('unsafe extraction');return {rows:"+json.dumps(rows)+"}};return {}},release(){}};return {connect:async()=>c,end(){}}}"
        (p/'database.mjs').write_text(js)
        out=subprocess.run(['node','--input-type=module','-',f.d,f.pd],cwd=f.base,input=cap.STATUS,capture_output=True,check=True)
        got=json.loads(out.stdout);self.assertEqual(got[0]['source'],f.ident);self.assertIsNone(got[1]['source']);self.assertNotIn(b'tasks',out.stdout)

    def test_lost_ack_and_resubmission_of_exact_target_never_releases_the_new_owner(self):
        f=self.make(); saved=copy.deepcopy(f.rows[f.d]); f.mode='crash_release'
        with self.assertRaises(KeyboardInterrupt):f.c.run()
        self.assertNotIn(f.d,f.rows);saved['epoch']='12.000000:124';f.rows[f.d]=saved
        c=f.restart();f.mode=None;self.assertEqual(c.run()['status'],'waiting_retained_cap')
        self.assertEqual(f.rows[f.d],saved);self.assertEqual(f.calls.count(('release',f.d)),1)
        self.assertTrue((f.base/f.items[7]['request']).exists());self.assertEqual(len(c.state['retained']),16)

    def test_guarded_release_module_uses_one_stock_transaction_and_binds_both_owners(self):
        f=self.make();p=f.base/'platform';p.mkdir();log=f.base/'calls'
        (p/'record-removals.mjs').write_text("export const lockRecordRemovals=async c=>c.query('owner_lock');")
        (p/'native-embedding-broker.mjs').write_text("export const NATIVE_EMBEDDING_NAMESPACE='ns';export async function releaseNativeEmbeddingRequest(pool,d){const c=await pool.connect();try{await c.query('BEGIN');await c.query('stock_release');await c.query('COMMIT');return {request_sha256:d,status:'released',removed:0}}catch(e){await c.query('ROLLBACK');throw e}finally{c.release()}}")
        (p/'database.mjs').write_text("import fs from 'node:fs';export function database(){return {async connect(){fs.appendFileSync('calls','connect\\n');return {async query(s,params){fs.appendFileSync('calls',s.split(' ').slice(0,2).join(' ')+'\\n');if(s.includes('current_user'))return {rows:[{u:'cm_processor'}]};if(s.includes('pg_try_advisory'))return {rows:[{ok:true}]};if(s.includes('n.request_digest d'))return {rows:JSON.parse(fs.readFileSync('rows'))};return {rows:[]}},release(){}}},end(){}}}")
        x={'d':f.pd,'hash':f.pd,'epoch':'1:1','tasks':60}; y={'d':f.d,'hash':f.d,'epoch':'1:2','tasks':24}
        for target,ok in [(y,True),(None,True),({**y,'epoch':'1:3'},False)]:
            (f.base/'rows').write_text(json.dumps([x]+([target] if target else [])));log.unlink(missing_ok=True)
            r=subprocess.run(['node','--input-type=module','-',f.pd,f.d,'1:1','1:2','60'],cwd=f.base,input=cap.RELEASE,capture_output=True)
            self.assertEqual(r.returncode==0,ok,r.stderr);ops=log.read_text().splitlines();self.assertEqual(ops.count('connect'),1)
            self.assertEqual(ops[:2],['connect','BEGIN']);self.assertIn('owner_lock',ops);self.assertEqual('stock_release' in ops,ok)
            self.assertEqual(ops[-1],'COMMIT' if ok else 'ROLLBACK');self.assertEqual(sum('pg_try_advisory' in x for x in ops),2)

    def test_stream_output_ceiling(self):
        with self.assertRaisesRegex(cap.Wait,'output exceeds'):
            cap.bounded([sys.executable,'-c','import sys;sys.stdout.buffer.write(b"x"*2000000)'],b'',2000)

if __name__=='__main__': unittest.main()
