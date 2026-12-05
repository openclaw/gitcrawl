package store

import (
	"reflect"
	"testing"
)

func TestMirrorContractLifecycle(t *testing.T) {
	ctx := t.Context()
	s := splitMirrorFixture(t)
	enable := func(version int64) ChangeContractRepair {
		t.Helper()
		r, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: version})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	legacy := enable(ChangeContractVersionGuarded)
	status, err := s.ChangeContractStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	enable(ChangeContractVersionMirror)
	current, err := s.ChangeContractStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !current.Armed || current.ContractVersion != 3 || current.Epoch != status.Epoch ||
		current.Generation != legacy.Generation+1 || current.SchemaVersion == status.SchemaVersion {
		t.Fatalf("old cursor still usable after upgrade: old %v/%d/%d, new %v/%d/%d",
			status.ContractVersion, status.Generation, status.SchemaVersion, current.ContractVersion, current.Generation, current.SchemaVersion)
	}
	for _, table := range current.Tables {
		if table.Table == "analytics_collection_state" && (!reflect.DeepEqual(table.KeyPrefixes, readerStateKeyPrefixes) || !table.Armed) {
			t.Fatal("source scope missing", table)
		}
	}
	if r := enable(0); r.Upgraded || len(r.Rearmed) > 0 || r.Generation != current.Generation {
		t.Fatal("idempotent enable", r)
	}
	if r, err := s.repairChangeContract(ctx); err != nil || len(r.Rearmed) != 0 {
		t.Fatal("ordinary reopen", r, err)
	}
	if err := s.SetAnalyticsState(ctx, "native_embed_inbox_v1:p:7", "fixture"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2}); err == nil {
		t.Fatal("accepted downgrade with active enrollment")
	}
	if _, err := s.DisableChangeContract(ctx); err == nil {
		t.Fatal("disabled active enrollment")
	}
	still, err := s.ChangeContractStatus(ctx)
	if err != nil || !still.Armed || still.Generation != current.Generation {
		t.Fatal("rejected disable disturbed the archive", err, still.Armed)
	}
	if _, err := s.DB().Exec("delete from analytics_collection_state where name='native_embed_inbox_v1:p:7'"); err != nil {
		t.Fatal(err)
	}
	if r := enable(2); !r.Upgraded || r.Generation != current.Generation+1 {
		t.Fatal("downgrade", r)
	}
	var n int
	if err := s.DB().QueryRow(`select count(*) from change_contract_tables where table_id>=47 or (table_name in ('comments','code_documents') and mode<>'table')`).Scan(&n); err != nil || n != 0 {
		t.Fatal("v3 coverage still installed", n, err)
	}
	if err := s.DB().QueryRow(`select count(*) from sqlite_schema where type='trigger' and name glob 'change_contract_thread_vectors_*'`).Scan(&n); err != nil || n != 0 {
		t.Fatal("v3 vector hooks survived downgrade", n, err)
	}
	enable(3)
	if _, err := s.DisableChangeContract(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().QueryRow(`select count(*) from sqlite_schema where name glob 'change_contract_*'`).Scan(&n); err != nil || n != 0 {
		t.Fatal("archive-private contract survived strip", n, err)
	}
}

func TestMirrorContractScopedStateAndTombstones(t *testing.T) {
	ctx := t.Context()
	s := splitMirrorFixture(t)
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err != nil {
		t.Fatal(err)
	}
	db := s.DB()
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	type event struct {
		table string
		op    int64
		key   string
	}
	check := func(stmt string, want ...event) {
		t.Helper()
		before := changeContractSequence(t, db)
		exec(stmt)
		rows := changeContractEntriesAfter(t, db, before)
		if got := changeContractSequence(t, db) - before; got != int64(len(want)) || len(rows) != len(want) {
			t.Fatalf("%s: advance=%d rows=%v want=%v", stmt, got, rows, want)
		}
		for i, r := range rows {
			if (event{r.Table, r.Op, r.Key}) != want[i] {
				t.Fatalf("%s: row %v want %v", stmt, r, want[i])
			}
		}
	}
	exec(`insert into code_snapshots(id,repo_id,source_root,git_sha,file_count,byte_count,indexed_at) values(5,1,'fixture','abc',1,4,'now')`)
	check(`insert into code_documents(id,snapshot_id,repo_id,path,language,content_hash,text_content,byte_size,updated_at) values(77,5,1,'file.txt','text','hash','text',4,'now')`, event{"code_documents", 1, "77"})
	check(`update code_documents set text_content='body' where id=77`, event{"code_documents", 2, "77"})
	check(`delete from code_documents where id=77`, event{"code_documents", 3, "77"})

	const state = "analytics_collection_state"
	grant := "org_watch_public_v1:sample"
	manifest := "org_code_manifest_v1:17"
	check(`insert into analytics_collection_state values('private_queue_name','{}','now')`)
	check(`update analytics_collection_state set name='org_watch_public_v1:sample' where name='private_queue_name'`, event{state, 1, grant})
	check(`update analytics_collection_state set value=value where name='org_watch_public_v1:sample'`)
	check(`update analytics_collection_state set value='{"repositories":[]}' where name='org_watch_public_v1:sample'`, event{state, 2, grant})
	check(`update analytics_collection_state set name='org_code_manifest_v1:17' where name='org_watch_public_v1:sample'`, event{state, 3, grant}, event{state, 1, manifest})
	check(`update analytics_collection_state set name='secret_internal' where name='org_code_manifest_v1:17'`, event{state, 3, manifest})
	check(`delete from analytics_collection_state where name='secret_internal'`)
	check(`insert into analytics_collection_state values('org_code_unborn_v1:17','{}','now')`, event{state, 1, "org_code_unborn_v1:17"})
	check(`delete from analytics_collection_state where name='org_code_unborn_v1:17'`, event{state, 3, "org_code_unborn_v1:17"})

	check(`insert into documents(id,thread_id,title,raw_text,dedupe_text,updated_at) values(7,1,'t','t','t','now')`, event{"documents", 1, "7"})
	check(`update documents set raw_text='new' where id=7`, event{"documents", 2, "7"})
	check(`delete from documents where id=7`, event{"documents", 3, "7"})
	check(`insert into thread_vectors(thread_id,basis,model,dimensions,content_hash,vector_json,vector_backend,created_at,updated_at) values(1,'title_original','model',2,'digest','[0,1]','openai','now','now')`, event{"thread_vectors", 1, `[1,"title_original","model"]`})
	check(`update thread_vectors set model='other' where thread_id=1`, event{"thread_vectors", 3, `[1,"title_original","model"]`}, event{"thread_vectors", 1, `[1,"title_original","other"]`})
	check(`delete from thread_vectors where thread_id=1`, event{"thread_vectors", 3, `[1,"title_original","other"]`})
	check(`insert into comments(id,thread_id,github_id,comment_type,body,raw_json) values(13,1,'21','issue_comment','test','{}')`, event{"comments", 1, "13"})
	check(`delete from comments where id=13`, event{"comments", 3, "13"})
	check(`insert into thread_exclusions values('fixture/repo',10,'pull_request',1,'gh10','now','owner_requested','p')`, event{"thread_exclusions", 1, `["fixture/repo",10]`})
	check(`insert into thread_excluded_nodes values('node1','fixture/repo',10)`, event{"thread_excluded_nodes", 1, "node1"})
	check(`delete from thread_excluded_nodes where node_id='node1'`, event{"thread_excluded_nodes", 3, "node1"})

	base := changeContractSequence(t, db)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`insert into analytics_collection_state values('org_code_unborn_v1:18','{}','now')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := changeContractSequence(t, db); got != base {
		t.Fatal("rolled-back source transaction advanced cursor", got, base)
	}
}

func TestMirrorContractRefusesPredecessorCoverage(t *testing.T) {
	s := splitMirrorFixture(t)
	ctx := t.Context()
	_, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3})
	if err != nil {
		t.Fatal(err)
	}
	// A predecessor last armed coarse comments metadata and matching triggers.
	_, err = s.DB().Exec("update change_contract_state set contract_version=2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.EnableChangeContract(ctx, ChangeContractEnableOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err = s.DB().Exec("update change_contract_state set contract_version=3")
	if err != nil {
		t.Fatal(err)
	}
	status, err := s.ChangeContractStatus(ctx)
	if err != nil || status.Armed {
		t.Fatal("claimed full coverage after predecessor rearm", err)
	}
	for _, row := range status.Tables {
		if row.Table == "comments" && (row.Armed || row.Mode != ChangeContractModeTable) {
			t.Fatal("claimed keyed comments", row)
		}
	}
	for _, f := range status.Families {
		if f.Family == "reader.coverage" && f.Armed {
			t.Fatal("claimed full coverage family", f)
		}
	}
	next, err := s.repairChangeContract(ctx)
	if err != nil || len(next.Rearmed) == 0 || next.Generation != status.Generation+1 {
		t.Fatal("requalification failed", next, err)
	}
}

func TestMirrorContractPartialAndColumnTransitions(t *testing.T) {
	s := splitMirrorFixture(t)
	ctx := t.Context()
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAnalyticsState(ctx, "native_embed_inbox_v1:p:17", "fixture"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("drop table change_contract_log"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err == nil {
		t.Fatal("partial archive admitted an upgrade with an active subscription")
	}
	if version := changeContractStoredVersion(ctx, s.DB()); version != 2 {
		t.Fatal("partial contract disturbed", version)
	}
	if _, err := s.DB().Exec("delete from analytics_collection_state where name='native_embed_inbox_v1:p:17'"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("alter table analytics_collection_state add column fixture_metadata text"); err != nil {
		t.Fatal(err)
	}
	status, err := s.ChangeContractStatus(ctx)
	if err != nil || status.Armed {
		t.Fatal("claimed old column guard was current", err)
	}
	if _, err := s.repairChangeContract(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("insert into analytics_collection_state(name,value,updated_at) values('org_watch_public_v1:fixture','{}','now')"); err != nil {
		t.Fatal(err)
	}
	cursor := changeContractSequence(t, s.DB())
	if _, err := s.DB().Exec("update analytics_collection_state set fixture_metadata='revised' where name='org_watch_public_v1:fixture'"); err != nil {
		t.Fatal(err)
	}
	rows := changeContractEntriesAfter(t, s.DB(), cursor)
	if len(rows) != 1 || rows[0].Key != "org_watch_public_v1:fixture" || rows[0].Op != ChangeContractOpUpdate {
		t.Fatal("new column not tracked", rows)
	}
}

func splitMirrorFixture(t *testing.T) *Store {
	t.Helper()
	s := changeContractFixture(t, 2048)
	if _, err := s.EnableRecordEfficiency(t.Context(), "2026-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMirrorContractRequiresPrivateLineage(t *testing.T) {
	ctx := t.Context()
	s := changeContractFixture(t, 2048)
	if _, err := s.DisableChangeContract(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err == nil {
		t.Fatal("unbound first activation succeeded")
	}
	status, err := s.ChangeContractStatus(ctx)
	if err != nil || status.Enabled {
		t.Fatal("wrong-lineage archive changed", err, status.Enabled)
	}
	if _, err := s.EnableRecordEfficiency(ctx, "2026-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("update change_contract_tables set table_name='thread_child_observation_memberships' where table_id=38"); err != nil {
		t.Fatal(err)
	}
	before := changeContractSequence(t, s.DB())
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err == nil {
		t.Fatal("accepted conflicting registered public ID")
	}
	if changeContractStoredVersion(ctx, s.DB()) != 2 || before != changeContractSequence(t, s.DB()) {
		t.Fatal("incompatible journal changed")
	}
}

func TestMirrorLayoutDisableAndRecovery(t *testing.T) {
	ctx := t.Context()
	s := splitMirrorFixture(t)
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); err != nil {
		t.Fatal(err)
	}
	if err := s.DisableRecordEfficiency(ctx); err == nil {
		t.Fatal("allowed removal of required v3 layout")
	}
	// A previously installed writer did not have this requirement; model its
	// missing marker and verify the retained, complete private map can recover.
	if _, err := s.DB().Exec("drop table record_efficiency_state"); err != nil {
		t.Fatal(err)
	}
	if status, err := s.ChangeContractStatus(ctx); err == nil || status.Armed {
		t.Fatal("certified missing layout", status.Armed, err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.DisableRecordEfficiency(ctx); err != nil {
		t.Fatal(err)
	}
}
