package store

import (
	"testing"
)

func TestMirrorContractScopedStateAndTombstones(t *testing.T) {
	ctx := t.Context()
	s := changeContractFixture(t, 2048)
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2}); err != nil {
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
	secondGrant := "org_watch_public_v1:second"
	check(`insert into analytics_collection_state values('private_queue_name','{}','now')`)
	check(`update analytics_collection_state set name='org_watch_public_v1:sample' where name='private_queue_name'`, event{state, 1, grant})
	check(`update analytics_collection_state set value=value where name='org_watch_public_v1:sample'`)
	check(`update analytics_collection_state set value='{"repositories":[]}' where name='org_watch_public_v1:sample'`, event{state, 2, grant})
	check(`update analytics_collection_state set name='org_watch_public_v1:second' where name='org_watch_public_v1:sample'`, event{state, 3, grant}, event{state, 1, secondGrant})
	check(`update analytics_collection_state set name='secret_internal' where name='org_watch_public_v1:second'`, event{state, 3, secondGrant})
	check(`delete from analytics_collection_state where name='secret_internal'`)
	check(`insert into analytics_collection_state values('org_watch_public_v1:third','{}','now')`, event{state, 1, "org_watch_public_v1:third"})
	check(`delete from analytics_collection_state where name='org_watch_public_v1:third'`, event{state, 3, "org_watch_public_v1:third"})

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
	if _, err := tx.Exec(`insert into analytics_collection_state values('org_watch_public_v1:rollback','{}','now')`); err != nil {
		t.Fatal(err)
	}
	var inside int
	if err := tx.QueryRow("select count(*) from change_contract_log where seq>? and table_id=42 and row_key='org_watch_public_v1:rollback'", base).Scan(&inside); err != nil || inside != 1 {
		t.Fatal("source write did not journal inside its transaction", inside, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := changeContractSequence(t, db); got != base {
		t.Fatal("rolled-back source transaction advanced cursor", got, base)
	}
}

func TestMirrorContractUpgradeReplayAndDowngrade(t *testing.T) {
	ctx := t.Context()
	s := changeContractFixture(t, 2048)
	enable := func(version int64) ChangeContractRepair {
		t.Helper()
		r, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: version})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	status := func() ChangeContractStatus {
		t.Helper()
		r, err := s.ChangeContractStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	old := status()
	enable(2)
	next := status()
	if !next.Armed || next.ContractVersion != 2 || next.Epoch != old.Epoch || next.Generation != old.Generation+1 || next.SchemaVersion == old.SchemaVersion {
		t.Fatal("old cursor valid after change", old.Generation, next.Generation)
	}
	if r := enable(0); len(r.Rearmed) > 0 || r.Generation != next.Generation {
		t.Fatal("unexpected second re-arm", r)
	}
	if _, err := s.DB().Exec("alter table analytics_collection_state add column fixture_meta text"); err != nil {
		t.Fatal(err)
	}
	drift := status()
	if drift.Armed {
		t.Fatal("v2 accepted old column coverage")
	}
	if _, err := s.repairChangeContract(ctx); err != nil {
		t.Fatal(err)
	}
	fixed := status()
	if !fixed.Armed || fixed.Generation != next.Generation+1 {
		t.Fatal("coverage repair did not invalidate cursor")
	}
	enable(1)
	back := status()
	if !back.Armed || back.ContractVersion != 1 || back.Generation != fixed.Generation+1 {
		t.Fatal("downgrade did not invalidate cursor")
	}
	before := changeContractSequence(t, s.DB())
	if _, err := s.DB().Exec("update threads set title=title where id=1"); err != nil {
		t.Fatal(err)
	}
	if changeContractSequence(t, s.DB()) != before+1 {
		t.Fatal("version 1 no-op update lost after downgrade")
	}
	var n int
	if err := s.DB().QueryRow("select count(*) from change_contract_tables where table_id>=40 or (table_name='code_documents' and mode<>'table')").Scan(&n); err != nil || n != 0 {
		t.Fatal("legacy coverage not restored", n, err)
	}
	if _, err := s.DB().Exec("update change_contract_tables set table_name='unrecognized' where table_id=38"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2}); err == nil {
		t.Fatal("accepted incompatible catalog")
	}
	if v, err := recordedChangeContractVersion(ctx, s.DB()); err != nil || v != 1 {
		t.Fatal("changed incompatible archive", v, err)
	}
}
