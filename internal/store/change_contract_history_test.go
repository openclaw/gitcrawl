package store

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestMirrorHistoryRowKeysAndRawOwners(t *testing.T) {
	s := splitMirrorFixture(t)
	ctx := t.Context()
	db := s.DB()
	enable := func(v int64) ChangeContractStatus {
		t.Helper()
		if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: v}); e != nil {
			t.Fatal(e)
		}
		r, e := s.ChangeContractStatus(ctx)
		if e != nil || !r.Armed {
			t.Fatal("coverage", e)
		}
		return r
	}
	prev := enable(3)
	fresh := enable(4)
	if fresh.Epoch != prev.Epoch || fresh.Generation != prev.Generation+1 || fresh.SchemaVersion == prev.SchemaVersion {
		t.Fatal("v3 cursor was not invalidated")
	}
	exec := func(q string) {
		t.Helper()
		if _, e := db.Exec(q); e != nil {
			t.Fatal(e)
		}
	}
	exec(`insert into comments(id,thread_id,github_id,comment_type,body,raw_json) values(8,1,'80','issue_comment','current','{}');
 insert into pull_request_review_threads(thread_id,review_thread_id,comments_json,raw_json,fetched_at) values(1,'R','[]','{}','now')`)
	baseline := changeContractSequence(t, db)
	exec(`insert into comment_revisions(id,comment_id,body,raw_json,recorded_at) values(9,8,'revision','{}','now');
 insert into pull_request_review_thread_revisions(id,thread_id,review_thread_id,comments_json,raw_json,fetched_at,recorded_at) values(10,1,'R','[]','{}','now','now');
 insert into thread_code_snapshots(id,thread_revision_id,created_at) values(11,1,'now');
 insert into thread_changed_files(snapshot_id,path,patch_hash) values(11,'a.go','p');
 insert into thread_hunk_signatures(id,snapshot_id,path,hunk_hash,context_hash,added_token_hash,removed_token_hash,created_at) values(12,11,'a.go','h','c','a','r','now');
 insert into pull_request_files(thread_id,position,path,raw_json,fetched_at) values(1,3,'a.go','{}','now');
 insert into pull_request_commits(thread_id,sha,raw_json,fetched_at) values(1,'abc','{}','now');
 insert into pull_request_checks(id,thread_id,name,raw_json,fetched_at) values(13,1,'check','{}','now');
 insert into github_workflow_runs(repo_id,run_id,raw_json,fetched_at) values(1,'44','{}','now')`)
	want := map[string]string{"comment_revisions": "9", "pull_request_review_thread_revisions": "10", "thread_code_snapshots": "11", "thread_changed_files": `[11,"a.go"]`, "thread_hunk_signatures": "12", "pull_request_files": `[1,3]`, "pull_request_commits": `[1,"abc"]`, "pull_request_checks": "13", "github_workflow_runs": `[1,"44"]`}
	for _, e := range changeContractEntriesAfter(t, db, baseline) {
		if e.Op != 1 || want[e.Table] != e.Key {
			t.Fatal("unexpected event", e)
		}
		delete(want, e.Table)
	}
	if len(want) != 0 {
		t.Fatal("missing keyed tables", want)
	}
	baseline = changeContractSequence(t, db)
	exec(`update comment_revisions set body='only historical row changed' where id=9;
 update thread_changed_files set path='b.go' where snapshot_id=11 and path='a.go';
 delete from thread_code_snapshots where id=11`)
	seen := map[string]bool{}
	for _, e := range changeContractEntriesAfter(t, db, baseline) {
		seen[e.Table] = true
		if e.Table == "comments" || e.Table == "threads" {
			t.Fatal("synthetic historical-only edit touched current owner", e)
		}
	}
	for _, name := range []string{"comment_revisions", "thread_changed_files", "thread_hunk_signatures", "thread_code_snapshots"} {
		if !seen[name] {
			t.Fatal("independent edit or cascade absent", name)
		}
	}
	// Two exact, near-identical raw provider observations force a retained base and delta.
	prefix := strings.Repeat("source-evidence-", 90)
	for _, raw := range []string{prefix + "a" + prefix, prefix + "b" + prefix} {
		if err := s.WithTx(ctx, func(tx *Store) error {
			return tx.retainRecordCheck(ctx, "threads", "1/pull_request/10", "now", raw, map[string]string{"source": "fixture"})
		}); err != nil {
			t.Fatal(err)
		}
		bytes, err := s.EvidenceRaw(ctx, StableHash(raw))
		if err != nil || string(bytes) != raw {
			t.Fatal("source bytes did not reconstruct", err)
		}
	}
	anchor, delta := StableHash(prefix+"a"+prefix), StableHash(prefix+"b"+prefix)
	var count int
	var recordedBase string
	if err := db.QueryRow("select count(*) from record_check_observations where source_table='threads' and source_key='1/pull_request/10' and evidence_sha256 in (?,?)", anchor, delta).Scan(&count); err != nil || count != 2 {
		t.Fatal("source observation-to-evidence links", count, err)
	}
	if err := db.QueryRow("select base_sha256 from record_evidence_blobs where sha256=? and depth=1 and delta_gzip is not null", delta).Scan(&recordedBase); err != nil || recordedBase != anchor {
		t.Fatal("hash-verified delta did not retain the expected base", recordedBase, err)
	}
	restore := enable(3)
	if restore.Generation != fresh.Generation+1 {
		t.Fatal("downgrade did not invalidate v4 cursor")
	}
	var ids []int64
	for _, v := range restore.Tables {
		if v.Present && v.TableID > 50 {
			ids = append(ids, v.TableID)
		}
		if v.Table == "pull_request_files" && v.Mode != "table" {
			t.Fatal("legacy child mode not restored")
		}
	}
	if !reflect.DeepEqual(ids, []int64(nil)) {
		t.Fatal("v4 hooks remained", ids)
	}
	if r, e := s.repairChangeContract(context.Background()); e != nil || len(r.Rearmed) != 0 {
		t.Fatal("restored v3 requires repair", r, e)
	}
}

func TestHistoryContractRefusesFutureVersions(t *testing.T) {
	ctx := t.Context()
	s := splitMirrorFixture(t)
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("update change_contract_state set contract_version=5"); err != nil {
		t.Fatal(err)
	}
	before := changeContractSequence(t, s.DB())
	var originalGeneration, originalCookie int
	if err := s.DB().QueryRow("select generation from change_contract_state").Scan(&originalGeneration); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().QueryRow("pragma schema_version").Scan(&originalCookie); err != nil {
		t.Fatal(err)
	}
	if st, err := s.ChangeContractStatus(ctx); err == nil || st.Armed {
		t.Fatal("accepted unknown status", err)
	}
	if _, err := s.repairChangeContract(ctx); err == nil {
		t.Fatal("accepted unknown repair")
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err == nil {
		t.Fatal("accepted unknown transition")
	}
	if _, err := s.BumpChangeContractGeneration(ctx, "future", time.Now()); err == nil {
		t.Fatal("accepted unknown bump")
	}
	if _, err := s.DisableChangeContract(ctx); err == nil {
		t.Fatal("accepted unknown disable")
	}
	if err := s.DisableRecordEfficiency(ctx); err == nil {
		t.Fatal("accepted unknown layout change")
	}
	var afterVersion, afterGeneration, afterCookie int
	if err := s.DB().QueryRow("select contract_version,generation from change_contract_state").Scan(&afterVersion, &afterGeneration); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().QueryRow("pragma schema_version").Scan(&afterCookie); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("update change_contract_state set contract_version='unexpected'"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err == nil {
		t.Fatal("relabeled malformed recorded ABI")
	}
	if _, err := s.DisableChangeContract(ctx); err == nil {
		t.Fatal("stripped malformed recorded ABI")
	}
	if _, err := s.DB().Exec("update change_contract_state set contract_version=X'34'"); err != nil {
		t.Fatal(err)
	}
	if st, err := s.ChangeContractStatus(ctx); err == nil || st.Armed {
		t.Fatal("accepted text-like blob ABI")
	}
	if _, err := s.DisableChangeContract(ctx); err == nil {
		t.Fatal("stripped text-like blob ABI")
	}
	if afterVersion != 5 || afterGeneration != originalGeneration || afterCookie != originalCookie || before != changeContractSequence(t, s.DB()) {
		t.Fatal("unknown contract changed")
	}
}
