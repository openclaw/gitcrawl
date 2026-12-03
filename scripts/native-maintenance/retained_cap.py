"""One read-only selection and one paid-result handoff at the native retention cap.

The caller holds the existing orchestrator lock. No submit, import or source writes.
"""
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

import archive_handoff as archive
import retention

CAP = 16
M = 1 << 20
REQUEST, RESPONSE = 16 * M, 128 * M
MODEL = 'text-embedding-3-small'
FORMAT = 'clawmmunity.native-embeddings.v1'
SHA = re.compile('[a-f0-9]{64}')
SOURCE = '6c9c1bea7d094397dcdfecfb50e693460592a5aa'  # native_bridge.go schema16 contract


class Wait(RuntimeError):
    """No safe slot; preserve both owners and retry on ordinary cadence."""


def need(condition, message):
    if not condition:
        raise Wait(message)


def private(path, directory=False):
    s = path.lstat()
    need(s.st_uid == os.getuid() and not s.st_mode & 0o077 and
         (stat.S_ISDIR(s.st_mode) if directory else stat.S_ISREG(s.st_mode) and s.st_nlink == 1),
         'nonexclusive or nonprivate native file: ' + path.name)
    return s


def read(path, limit):
    before = private(path)
    need(before.st_size <= limit, 'native file exceeds bound')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as f:
        need(os.path.samestat(os.fstat(f.fileno()), before), 'native file replaced')
        raw = f.read(limit + 1)
    need(len(raw) == before.st_size <= limit, 'native file size changed')
    return raw


def parse(raw):
    def unique(pairs):
        result = dict(pairs)
        need(len(result) == len(pairs), 'duplicate JSON key')
        return result
    return json.loads(raw, object_pairs_hook=unique, parse_constant=lambda _: need(False, 'nonfinite JSON'))


async def pipe(argv, raw, limit):
    """Bound both output streams while the child is running, not after capture_output."""
    p = await asyncio.create_subprocess_exec(*argv, stdin=asyncio.subprocess.PIPE,
                  stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)

    async def send():
        try:
            p.stdin.write(raw)
            await p.stdin.drain()
        finally:
            p.stdin.close()

    async def take(stream, cap):
        buf = bytearray()
        while chunk := await stream.read(65536):
            need(len(buf) + len(chunk) <= cap, 'processor output exceeds bound')
            buf.extend(chunk)
        return bytes(buf)

    tasks = [asyncio.create_task(c) for c in (send(), take(p.stdout, limit), take(p.stderr, 65536), p.wait())]
    try:
        _, out, err, rc = await asyncio.wait_for(asyncio.gather(*tasks), timeout=90)
        if rc:
            raise Wait('native_request_inflight' if b'native_request_inflight' in err else 'processor refused cap operation')
        return out
    finally:
        for task in tasks:
            task.cancel()
        if p.returncode is None:
            try:
                p.kill()
            except ProcessLookupError:
                pass
        await asyncio.gather(*tasks, return_exceptions=True)
        # Drain buffered data so asyncio can close a paused pipe after SIGKILL.
        await asyncio.gather(p.stdout.read(), p.stderr.read(), p.wait())


def bounded(argv, raw, limit):
    return asyncio.run(pipe(argv, raw, limit))


# The installed CLI's inspect parses local bytes, not current ownership/status.
# Use its existing processor/database identity in a bounded, read-only snapshot.
# Return no inputs, provider IDs, task lists or vectors. Digests are SQL parameters.
STATUS = b'''import {database} from './platform/database.mjs';
const ids=process.argv.slice(2);if(!ids.length||ids.length>17||ids.some(x=>!/^[0-9a-f]{64}$/.test(x)))throw Error('scope');
const p=database(),c=await p.connect();try{
 await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');await c.query("SET LOCAL statement_timeout='8s'");
 if((await c.query('select current_user u')).rows[0].u!=='cm_processor')throw Error('role');
 const r=await c.query(`select n.request_digest d,encode(sha256(convert_to(n.raw_request,'UTF8')),'hex') envelope,
 case when strpos(n.raw_request,',"tasks":') between 1 and 8192 then
 left(n.raw_request,strpos(n.raw_request,',"tasks":')-1) end header,
 extract(epoch from n.created_at)::text||':'||n.xmin::text epoch,count(v.hash)::int tasks,count(v.embedding)::int ready,
 count(v.lease_id)::int leased,count(*) filter(where exists(select 1 from owner_record_removals o
 where o.dataset='gitcrawl/history/threads' and o.native_key->>0=r.native_thread_id::text))::int excluded
 from native_embedding_envelopes n left join native_embedding_requests r on r.request_digest=n.request_digest
 left join embedding_values v on v.hash=r.embedding_hash where n.request_digest=any($1::text[])
 group by n.request_digest,n.created_at,n.xmin::text,n.raw_request`,[ids]);await c.query('ROLLBACK');
 for(const row of r.rows){let source=null;try{source=JSON.parse(row.header+'}').source_binding}catch{} delete row.header;row.source=source}
 console.log(JSON.stringify(r.rows));
}finally{c.release();await p.end()}'''


# Decorate only the pool passed to the stock transaction(pool, work) API. Its
# BEGIN starts the real transaction; admit under the owner and both request
# locks *on that client* before forwarding any broker statement, unchanged.
# No separately waiting guardian connection and no second release implementation.
RELEASE = b'''import {database} from './platform/database.mjs';
import {NATIVE_EMBEDDING_NAMESPACE as ns,releaseNativeEmbeddingRequest as release} from './platform/native-embedding-broker.mjs';
import {lockRecordRemovals} from './platform/record-removals.mjs';
const [pd,d,epoch,targetEpoch,count]=process.argv.slice(2);if(![pd,d].every(x=>/^[0-9a-f]{64}$/.test(x))||pd===d)throw Error('scope');
const p=database();async function admit(c){
 await c.query("SET LOCAL statement_timeout='8s'");await c.query("SET LOCAL lock_timeout='2s'");
 if((await c.query('select current_user u')).rows[0].u!=='cm_processor')throw Error('role');
 await lockRecordRemovals(c,'gitcrawl/history/threads');
 for(const digest of [pd,d].sort()){
  if(!(await c.query('select pg_try_advisory_xact_lock(hashtext($1)) ok',[ns+digest])).rows[0].ok)throw Error('busy');
 }
 const r=await c.query(`select n.request_digest d, extract(epoch from n.created_at)::text||':'||n.xmin::text epoch,
 count(v.hash)::int tasks,encode(sha256(convert_to(n.raw_request,'UTF8')),'hex') hash from native_embedding_envelopes n
 left join native_embedding_requests r on r.request_digest=n.request_digest left join embedding_values v on v.hash=r.embedding_hash
 where n.request_digest=any($1::text[]) group by n.request_digest,n.created_at,n.xmin::text,n.raw_request`,[[pd,d]]);
 const x=r.rows.find(row=>row.d===pd),y=r.rows.find(row=>row.d===d);
 if(!x||x.hash!==pd||x.epoch!==epoch||x.tasks!==Number(count)||y&&(y.hash!==d||y.epoch!==targetEpoch))throw Error('owner_changed');
}
const guarded={async connect(){const c=await p.connect();let started=false;return {
 release:()=>c.release(true),async query(...args){
  if(started)return c.query(...args);
  if(args.length!==1||args[0]!=='BEGIN')throw Error('unsupported_stock_transaction');
  started=true;const began=await c.query(...args);await admit(c);return began;
 }}}};
try{console.log(JSON.stringify(await release(guarded,d)))}
catch(e){console.error(e.message==='native_request_inflight'?'native_request_inflight':'guarded_release_refused');process.exitCode=1}
finally{await p.end()}'''


def status(c, ids):
    cmd = c.c['broker']
    need(cmd[-2:] == ['node', 'platform/native-embedding-cli.mjs'] and len(ids) <= CAP + 1,
         'unsupported processor metadata route')
    rows = parse(c.cap_call(cmd[:-1] + ['--input-type=module', '-', *ids], STATUS, 128 * 1024))
    by = {r['d']: r for r in rows}
    need(len(by) == len(rows) and set(by) <= set(ids), 'invalid processor status scope')
    return by


def go_json(obj):
    # encoding/json.Marshal's compact UTF-8 and HTML escaping, native string fields only.
    s = json.dumps(obj, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    for ch in '<>&\u2028\u2029':
        s = s.replace(ch, '\\u%04x' % ord(ch))
    return s.encode()


def scope(c):
    # The stock native status does not expose partial-scope semantic bindings.
    # Full-native's digest has exactly two documented members and no omissions.
    binary = Path(c.c['binary'])
    need(retention.digest(archive.read_bounded(binary, 128*M)) == c.c['binary_sha256'], 'scope binary changed')
    v = parse(c.cap_call([str(binary), 'scope-status', '--db', c.c['db']], b'', 32768))
    need(v.get('ready') is True and v.get('provider_complete') is True and v.get('mode') == 'full-native'
         and type(v.get('unavailable')) is int and v['unavailable'] == 0, 'no current full-native scope witness')
    policy = b'gitcrawl.available-subset.v1:isolated-n0-NOT_FOUND;fresh-discovery;exact-vectors;partial-no-prune'
    return retention.digest(go_json(['full-native', retention.digest(policy)]))


def permit(c):
    raw = c.cap_call(c.c['broker'] + ['exclusions'], b'', M)
    p = parse(raw)
    ids = p.get('excluded_thread_ids')
    need(p.get('format') == 'gitcrawl.embedding.exclusions.v1' and p.get('dataset') == 'gitcrawl/history/threads'
         and isinstance(ids, list) and all(isinstance(i, str) and re.fullmatch('[1-9][0-9]*', i) for i in ids),
         'invalid current consumer policy')
    identity = retention.archive_identity(c)
    availability = c.cap_scope()
    need(identity['schema_version'] == 16, 'unsupported archive schema')
    with closing(sqlite3.connect(Path(c.c['db']).resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as db:
        rows = db.execute('select number,kind,original_thread_id,github_id from thread_exclusions '
                          'where repository=? order by number', ('openclaw/openclaw',)).fetchall()
    need(identity == retention.archive_identity(c), 'archive identity changed')
    native = [[n, k, str(i), g] for n, k, i, g in rows]
    return (raw, identity, retention.digest(go_json(native)), set(ids) | {i for _, _, i, _ in native},
            {n for n, _, _, _ in native}, {g for _, _, _, g in native}, availability)


def context_ok(source, permissions):
    _, identity, owner, *_ = permissions
    return (isinstance(source, dict) and all(source.get(k) == v for k, v in identity.items()) and
            source.get('source_commit') == SOURCE and source.get('owner_exclusions_sha256') == owner and
            source.get('availability_sha256') == permissions[6] and SHA.fullmatch(source.get('consumer_exclusions_sha256', '')))


def submitted(c, e):
    d, ex, sub = e.get('sha256', ''), e.get('export', {}), e.get('submit', {})
    size, count = ex.get('request_bytes'), ex.get('tasks')
    return (SHA.fullmatch(d) and re.fullmatch('[a-f0-9]{32}-request\\.json', e.get('request', '')) and
            ex.get('request_path') == str(c.base / e['request']) and ex.get('request_sha256') == d == sub.get('request_sha256')
            and sub.get('status') == 'submitted' and sub.get('format') == FORMAT and sub.get('model') == MODEL == ex.get('model')
            and sub.get('dimensions') == 1536 == ex.get('dimensions') and type(count) is int and 1 <= count <= 2000
            and sub.get('tasks') == count and type(size) is int and 0 < size <= REQUEST)


def matches(row, e, permissions, ready=False):
    return (row and row.get('envelope') == e['sha256'] and row.get('tasks') == e['export']['tasks'] and
            row.get('excluded') == 0 and context_ok(row.get('source'), permissions) and
            (not ready or row.get('ready') == row['tasks'] and row.get('leased') == 0))


def request(c, e, raw, permissions):
    need(len(raw) == e['export']['request_bytes'] and retention.digest(raw) == e['sha256'], 'submitted bytes changed')
    q = parse(raw); scope, source, tasks = q['scope'], q['source_binding'], q['tasks']
    need(q['format'] == 'gitcrawl.embedding.request.v1' and q['repository'] == 'openclaw/openclaw' and
         q['model'] == MODEL and q['dimensions'] == 1536 and q['basis'] == 'title_original' and
         q['native_hash_version'] == 'embedding:v5' and re.fullmatch('[a-f0-9]{32}', q['request_id']) and
         scope == {'max_tasks': e['export']['task_cap'], 'max_packet_bytes': REQUEST, 'include_closed': False,
                   'max_input_bytes': 7000, 'max_input_runes': 6000} and scope['include_closed'] is False and
         type(scope['max_tasks']) is int and len(tasks) == e['export']['tasks'] <= scope['max_tasks'] <= 2000 and
         context_ok(source, permissions), 'native packet scope/signature differs')
    _, _, _, blocked, numbers, providers, _ = permissions
    seen = set()
    for t in tasks:
        x, text = t['thread_binding'], t['input']; b = text.encode()
        need(re.fullmatch('[1-9][0-9]*', x['thread_id']) and x['github_id'] and type(x['number']) is int and x['number'] > 0
             and x['kind'] in ('issue', 'pull_request') and x['thread_id'] not in blocked and x['number'] not in numbers
             and x['github_id'] not in providers, 'currently excluded or invalid native identity')
        material = ('embedding:v5:max_runes=6000:max_bytes=7000:title_original:' + MODEL + '\n').encode() + b
        need(0 < len(b) == t['input_bytes'] <= 7000 and len(text) == t['input_runes'] <= 6000 and
             retention.digest(b) == t['input_sha256'] and retention.digest(material) == t['native_content_hash'],
             'invalid native input hash or size')
        # Stock Go request bytes preserve struct member order. Refuse differently
        # serialized or unknown producers rather than recreating a native signature.
        signed = go_json({'RequestID': q['request_id'], 'Source': source, 'Task': {**t, 'task_id': ''}})
        need(t['task_id'] == retention.digest(signed) and t['task_id'] not in seen, 'invalid native task signature')
        seen.add(t['task_id'])
    return q


def exclusive(c, e, missing=False):
    d = e['sha256']; result = e.get('result', d + '-result.json')
    need(result == d + '-result.json', 'unexpected working result name')
    names = {e['request'], result}
    for other in [c.state['pending'], *c.state['retained']]:
        if other is not e:
            need(other.get('sha256') != d and not names.intersection([other.get('request'), other.get('result')]),
                 'shared working reference')
    for name in names:
        try:
            path = retention.working_file(c, e, name, limit=REQUEST if name==e['request'] else RESPONSE)
        except RuntimeError as error:
            raise Wait(str(error)) from error
        if path.exists():
            private(path)
        elif name == e['request'] and not missing:
            raise Wait('retained working request absent')


def directory(c, d):
    root = c.base / 'completed-broker-archive'; path = root / d
    for part in (root, path):
        if part.is_symlink() or part.exists():
            private(part, directory=True)
    return path


def verified_files(c, e, intent):
    path = directory(c, e['sha256']); checksum = intent['manifest_sha256']
    need(SHA.fullmatch(checksum) and Path(intent['manifest']) == path / ('manifest-' + checksum + '.json'),
         'wrong archive manifest path')
    raw = read(Path(intent['manifest']), M); proof = parse(raw)
    need(retention.digest(raw) == checksum and proof['format'] == 'gitcrawl.completed-broker-archive.v1' and
         proof['request_sha256'] == e['sha256'] and proof['result_sha256'] == e['result_sha256'] and
         proof['source_identity'] == retention.archive_identity(c) and
         set(proof['files']) == {'request.json', 'result.json', 'bindings.json'}, 'archive manifest differs')
    entry = {k: v for k, v in e.items() if k != 'archive_handoff'}
    original = retention.encoded(entry); name = 'entry-' + retention.digest(original) + '.json'
    need(proof['original_entry'] == name and proof['original_entry_sha256'] == retention.digest(original)
         and read(path/name, REQUEST) == original, 'archived owner differs')
    blobs = []
    for name, limit in [('request.json', REQUEST), ('result.json', RESPONSE), ('bindings.json', REQUEST)]:
        b = read(path/name, limit)
        need(proof['files'][name] == {'bytes': len(b), 'sha256': retention.digest(b)}, 'archive bytes differ')
        blobs.append(b)
    return blobs


def validate_result(raw, q, d):
    import math
    v = parse(raw); tasks = {t['task_id']: t['input_sha256'] for t in q['tasks']}
    need(v.get('format') == FORMAT and v.get('request_sha256') == d and v.get('model') == MODEL and
         v.get('status') == 'complete' and all(type(v.get(k)) is int and v[k] == n for k, n in
         [('dimensions', 1536), ('tasks', len(tasks)), ('ready', len(tasks)), ('pending', 0), ('failed', 0)])
         and isinstance(v.get('results'), list) and len(v['results']) == len(tasks), 'incomplete or misbound result')
    for r in v['results']:
        vector = r['vector']; task = r['task_id']
        need(task in tasks and tasks.pop(task) == r['input_sha256'] and isinstance(vector, list) and len(vector) == 1536
             and all(type(n) in (float, int) and math.isfinite(n) for n in vector) and any(vector),
             'bad result vector or task binding')


def evidence(c, e, req, out, permissions):
    q = request(c, e, req, permissions); validate_result(out, q, e['sha256'])
    return (req, out, retention.encoded({'request_header': {k: v for k, v in q.items() if k != 'tasks'},
            'tasks': [{k: v for k, v in t.items() if k != 'input'} for t in q['tasks']]}), permissions[1])


def disk_owner(c):
    # Ignore unrelated controller diagnostics, but never infer ownership from an
    # uncheckpointed submit or from a locally edited retained entry.
    disk = parse(read(c.statepath, 32*M))
    need(disk.get('pending') == c.state.get('pending') and disk['retained'] == c.state['retained'],
         'native ownership not checkpointed')


def recover(c):
    from types import SimpleNamespace
    private(c.base, directory=True); disk_owner(c)
    entries = c.state['retained']; p = c.state.get('pending', {})
    need(len(entries) == CAP and len({e['sha256'] for e in entries}) == CAP and submitted(c, p) and
         not any(k in p for k in ('stage', 'invalidated', 'native_receipt', 'native_publication')),
         'need exactly 16 distinct retained owners and a submitted pending successor')
    pd = p['sha256']; need(all(e['sha256'] != pd for e in entries), 'successor is retained')
    intents = [e for e in entries if 'archive_handoff' in e or 'retirement' in e]
    need(not c.state.get('scope_retirement_pending') and len(intents) <= 1 and not any('retirement' in e for e in intents),
         'conflicting native retirement intent; review required')
    permissions = permit(c)
    pool = []
    for e in intents or entries:
        if submitted(c, e) and not any(k in e for k in ('invalidated', 'native_publication', 'native_receipt', 'stage')):
            pool.append(e)
    reservation = c.state.get('cap_recovery')
    if reservation:
        need(reservation.get('successor') == pd, 'reserved successor changed')
        pool = [e for e in pool if e['sha256'] == reservation.get('target')]
        need(len(pool) == 1, 'reserved target changed')
    rows = status(c, [pd, *(e['sha256'] for e in pool)])
    def successor(rows, permissions):
        need(matches(rows.get(pd), p, permissions), 'successor ownership, exclusions or archive changed')
        q = request(c, p, read(retention.owned_file(c.base, p['request']), REQUEST), permissions)
        need(rows[pd]['source'] == q['source_binding'], 'successor metadata differs')
        return q['source_binding']['availability_sha256']
    availability = successor(rows, permissions)
    epoch = rows[pd].get('epoch'); need(isinstance(epoch,str) and re.fullmatch(r'[0-9]+(?:\.[0-9]+)?:[0-9]+',epoch), 'missing successor ownership epoch')
    if reservation:need(reservation.get('epoch')==epoch,'reserved successor ownership changed')
    pool = [e for e in pool if intents or (matches(rows.get(e['sha256']), e, permissions, ready=True) and
            rows[e['sha256']]['source']['availability_sha256'] == availability)]
    # Prefer the smallest known ready request. Rotate tie/order after a failed
    # selection so a locally invalid/ineligible entry cannot monopolize cadence.
    pool.sort(key=lambda e: (e['export']['tasks'], e['export']['request_bytes'], e['sha256']))
    cursor = c.state.get('cap_scan_after'); ids = [e['sha256'] for e in pool]
    if cursor in ids:
        n = ids.index(cursor) + 1; pool = pool[n:] + pool[:n]
    need(pool, 'no complete eligible retained envelope or resumable intent')
    e = pool[0]; d = e['sha256']; intent = e.get('archive_handoff')
    target_epoch = (intent.get('target_epoch') if intent is not None else
                    reservation.get('target_epoch') if reservation else rows[d].get('epoch'))
    need(target_epoch is None and intent and d not in rows or isinstance(target_epoch,str) and
         re.fullmatch(r'[0-9]+(?:\.[0-9]+)?:[0-9]+',target_epoch) and
         (d not in rows or rows[d].get('epoch') == target_epoch), 'target ownership epoch missing or changed')
    need(retention.target_allowed(c, e, claim=True), 'one retained target already selected this run')
    c.state['cap_scan_after'] = d; c.checkpoint()
    path = directory(c, d)
    exclusive(c, e, missing=bool(intent and intent.get('stage') == 'released'))
    for name in (d + '-receipt.json', d + '-retirement-receipt.json'):
        prior = c.base/name
        need(not prior.exists() and not prior.is_symlink(), 'prior native retirement/completion receipt exists')
    need(not (path/'retirement-receipt.json').is_symlink(), 'unsafe retirement receipt')
    if (path/'retirement-receipt.json').exists():
        need(intent and intent.get('stage') == 'released', 'prior retirement receipt exists')
        read(path/'retirement-receipt.json', M)
    result_name = d + '-result.json'; result_path = c.base / result_name
    def recheck(allow_absent=False, require_absent=False):
        disk_owner(c); fresh = permit(c); live = status(c, [pd, d]); avail = successor(live, fresh)
        need(live[pd].get('epoch') == epoch and (not require_absent or d not in live) and avail == availability and (allow_absent and d not in live or
             matches(live.get(d), e, fresh, ready=True) and live[d].get('epoch') == target_epoch and live[d]['source']['availability_sha256'] == avail),
             'target ownership, readiness, lease or exclusions changed')
        return fresh
    if intent is None:
        # Snapshot eligibility (including current owner exclusions signature) is
        # checked before opening old bytes. Broker result rechecks actual ownership
        # and exclusions transactionally, and cannot submit/create a job.
        req = read(c.base/e['request'], REQUEST); q = request(c, e, req, permissions)
        need(q['source_binding'] == rows[d]['source'], 'target metadata differs')
        if e.get('result'):
            out = read(result_path, RESPONSE); need(retention.digest(out) == e['result_sha256'], 'local result changed')
        else:
            out = c.cap_call(c.c['broker'] + ['result'], req, RESPONSE)
        permissions = recheck(); ev = evidence(c, e, req, out, permissions)
        exclusive(c, e); need(read(c.base/e['request'], REQUEST) == req, 'working request changed')
        if result_path.exists():
            need(read(result_path, RESPONSE) == out, 'existing working result differs')
        c.state['cap_recovery'] = {'target': d, 'successor': pd, 'epoch':epoch, 'target_epoch':target_epoch}; c.checkpoint()
        retention.immutable_bytes(result_path, out)
        candidate = {**e, 'result': result_name, 'result_sha256': retention.digest(out)}
        # Refuse foreign/nonexclusive or oversized partial files before the common
        # immutable writer reads an existing path. Never sweep unrelated files.
        for name, limit in [('request.json', REQUEST), ('result.json', RESPONSE), ('bindings.json', REQUEST),
                            ('entry-' + retention.digest(retention.encoded(candidate)) + '.json', REQUEST)]:
            part = path/name
            if part.is_symlink() or part.exists():
                read(part, limit)
        view = SimpleNamespace(base=c.base, policy=SimpleNamespace(read_bytes=lambda: permissions[0]))
        intent = archive.manifest(view, candidate, ev)
        intent.update(successor_request_sha256=pd, successor_epoch=epoch, target_epoch=target_epoch, cap_reconciliation=1)
        e.update(candidate, archive_handoff=intent); c.checkpoint()
    need(intent['stage'] in ('released', 'release_intent') and intent.get('successor_request_sha256') == pd and intent.get('successor_epoch', epoch) == epoch,
         'archive intent not bound to current successor')
    permissions = recheck(allow_absent=True, require_absent=intent['stage']=='released')
    # On replay, the processor may already have released the target. The local
    # immutable intent must stand independently; never fetch another result.
    req, out, bindings = verified_files(c, e, intent)
    ev = evidence(c, e, req, out, permissions)
    need(ev[2] == bindings and retention.digest(out) == e['result_sha256'] and
         parse(req)['source_binding']['availability_sha256'] == availability, 'archived evidence differs')
    def originals():
        exclusive(c, e, missing=intent['stage'] == 'released')
        for name, limit, value in [(e['request'], REQUEST, req), (result_name, RESPONSE, out)]:
            f = c.base/name
            if f.exists():
                need(read(f, limit) == value, 'exclusive working copy differs')
            else:
                need(intent['stage'] == 'released', 'working evidence missing before release')
    def release():
        fresh = recheck(allow_absent=True)
        request(c, e, req, fresh); originals()
        return parse(c.cap_call(c.c['broker'][:-1] + ['--input-type=module','-',pd,d,epoch,target_epoch or '-',str(p['export']['tasks'])], RELEASE, M))
    def check_release(r):
        need(r.get('request_sha256') == d and r.get('status') == 'released' and type(r.get('removed')) is int
             and 0 <= r['removed'] <= e['export']['tasks'], 'invalid release receipt')
    def check_receipt(f, value):
        need(read(f, M) == retention.encoded(value), 'retirement receipt readback differs')
    def finish_cleanup():
        fresh = recheck(allow_absent=True, require_absent=True)
        request(c,e,req,fresh); verified_files(c, e, intent); originals()
        c.state.pop('cap_recovery', None)  # persisted with removal only
    ok = archive.finish_one(c, e, Path(intent['manifest']), release, check_release, finish_cleanup, check_receipt)
    need(ok, 'active release lease')
    disk_owner(c)
    need(len(entries) == CAP - 1 and not (c.base/e['request']).exists() and not result_path.exists(),
         'cap retirement checkpoint incomplete')
    return {'request_sha256': d, 'successor_request_sha256': pd, 'manifest_sha256': intent['manifest_sha256'],
            'retirement_receipt_sha256': retention.digest(read(path/'retirement-receipt.json', M))}
