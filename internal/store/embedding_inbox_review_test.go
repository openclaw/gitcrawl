package store

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func reviewInboxFixture(t *testing.T, basis string) (*Store, InboxPolicy, InboxAuthorize) {
	t.Helper()
	ctx := t.Context()
	s, e := Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close() })
	_, e = s.EnableRecordEfficiency(ctx, "2026-01-01T00:00:00Z")
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2})
	if e != nil {
		t.Fatal(e)
	}
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	p := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: basis, Model: "fixture", Dimensions: 2}
	auth := func(context.Context, *Store, InboxPolicy) error { return nil }
	if e = s.EnrollEmbeddingInbox(ctx, p, auth); e != nil {
		t.Fatal(e)
	}
	return s, p, auth
}
func TestInboxScopedEvidenceAndSubtreeReplay(t *testing.T) {
	ctx := t.Context()
	s, p, auth := reviewInboxFixture(t, "title_original")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	th := Thread{RepoID: p.RepoID, GitHubID: "177", Number: 17, Kind: "issue", State: "open", Title: "known title", Body: "known body", RawJSON: `{"node_id":"N17"}`, LabelsJSON: `[]`, AssigneesJSON: `[]`, UpdatedAt: "2026-01-01"}
	var e error
	th.ID, e = s.UpsertThread(ctx, th)
	must(e)
	cm := Comment{ThreadID: th.ID, GitHubID: "77", CommentType: "issue_comment", AuthorLogin: "member", Body: "child text", RawJSON: `{"node_id":"other-child"}`}
	_, e = s.UpsertComment(ctx, cm)
	must(e)
	_, e = s.UpsertDocument(ctx, BuildNativeDocument(th, []Comment{cm}, nil, nil))
	must(e)
	_, e = s.DB().Exec(`insert into thread_exclusions values('other/removed',7,'issue',42,'42','now','owner_requested','fixture');insert into thread_excluded_nodes values('other-child','other/removed',7)`)
	must(e)
	calls := 0
	tr := InboxTransport{Authorize: auth, Fence: func(c context.Context, f func(context.Context) error) error { return f(c) }, Embed: func(context.Context, InboxPolicy, InboxJob) ([]float64, error) { calls++; return []float64{1, 0}, nil }}
	_, e = s.DrainEmbeddingInbox(ctx, p.RepoID, 5, tr)
	must(e)
	if calls != 0 {
		t.Fatal("foreign excluded child sent")
	}
	_, e = s.DB().Exec(`insert into thread_excluded_nodes values('unrelated','other/removed',7);delete from thread_excluded_nodes where node_id='other-child'`)
	must(e)
	_, e = s.SeedEmbeddingInbox(ctx, p.RepoID, 2)
	must(e)
	_, e = s.DrainEmbeddingInbox(ctx, p.RepoID, 5, tr)
	must(e)
	if calls != 1 {
		t.Fatal("positively reproduced document blocked", calls)
	}
	_, e = s.DB().Exec(`insert into thread_vectors(thread_id,basis,model,dimensions,content_hash,vector_json,vector_backend,created_at,updated_at) values(?,'dedupe_text','other',2,'other','[0,1]','openai','now','now')`, th.ID)
	must(e)
	var count int
	must(s.DB().QueryRow(`select count(*) from thread_vectors where thread_id=?`, th.ID).Scan(&count))
	if count != 2 {
		t.Fatal(count)
	}
	en, e := s.inboxLoad(ctx, p.RepoID)
	must(e)
	var cursor int64
	must(s.DB().QueryRow(`select cast(value as integer) from analytics_collection_state where name=?`, inboxKey("s", p.RepoID)).Scan(&cursor))
	keeper := th
	keeper.ID = 0
	keeper.Number = 88
	keeper.GitHubID = "888"
	keeper.RawJSON = `{"node_id":"keeper"}`
	keeper.ID, e = s.UpsertThread(ctx, keeper)
	must(e)
	keepComment := cm
	keepComment.ThreadID = keeper.ID
	keepComment.GitHubID = "8888"
	keepComment.RawJSON = `{"node_id":"keeper-comm"}`
	_, e = s.UpsertComment(ctx, keepComment)
	must(e)
	_, e = s.UpsertDocument(ctx, BuildNativeDocument(keeper, []Comment{keepComment}, nil, nil))
	must(e)
	plan, e := s.PlanThreadPurge(ctx, p.Repository, []int{17})
	if s.hasTable(ctx, "record_check_observations") {
		if e == nil || !strings.Contains(e.Error(), "separate record-evidence ownership repair") {
			t.Fatal("private split did not preserve its native purge refusal", e)
		}
		var untouched int
		must(s.DB().QueryRow(`select count(*) from thread_vectors where thread_id=?`, th.ID).Scan(&untouched))
		if untouched != 2 {
			t.Fatal("refused purge changed rows")
		}
		return
	}
	must(e)
	_, e = s.PurgeThreads(ctx, p.Repository, []int{17}, plan.PlanID)
	must(e)
	d, _, e := s.ReadEmbeddingInboxChanges(ctx, p.RepoID, InboxChangeCursor{Epoch: en.Epoch, Through: cursor}, 128, auth)
	must(e)
	for _, change := range d {
		if change.Table == "threads" && change.Op == "subtree_removed" && change.Number == 17 {
			count = 0
		}
	}
	var fresh int
	must(s.DB().QueryRow(`select count(*) from thread_vectors where thread_id=?`, th.ID).Scan(&fresh))
	if count != fresh || fresh != 0 {
		t.Fatal("subtree replay disagreed with fresh source", count, fresh)
	}
}
func TestInboxClockOnlyReactivationAndDDLGap(t *testing.T) {
	ctx := t.Context()
	s, p, auth := reviewInboxFixture(t, "llm_key_summary")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	id, e := s.UpsertThread(ctx, Thread{RepoID: p.RepoID, GitHubID: "g", Number: 2, Kind: "issue", State: "open", Title: "title", RawJSON: `{}`, LabelsJSON: `[]`, AssigneesJSON: `[]`, UpdatedAt: "2026-04-26T00:00:00Z"})
	must(e)
	db := s.DB()
	_, e = db.Exec(`update threads set updated_at_gh=null,observation_sequence=0,evidence_observation_sequence=0 where id=?`, id)
	must(e)
	split := s.hasTable(ctx, "record_efficiency_state")
	if split {
		_, e = db.Exec(`update thread_checks set observation_sequence=0,evidence_observation_sequence=0,evidence_source_updated_at='',content_evidence_source_snapshot='',checked_at='2026-04-30T00:00:00Z' where thread_id=?`, id)
		must(e)
	}
	_, e = db.Exec(`insert into thread_revisions(id,thread_id,content_hash,title_hash,body_hash,labels_hash,created_at) values(71,?,'h','t','b','l','2026-04-25T00:00:00Z');insert into thread_key_summaries(thread_revision_id,summary_kind,prompt_version,provider,model,input_hash,output_hash,key_text,created_at) values(71,'llm_key_summary','v1','openai','fixture','in','out','accepted','2026-04-26T00:00:00Z')`, id)
	must(e)
	get := func(n int) {
		t.Helper()
		rows, e := s.NextEmbeddingInbox(ctx, p.RepoID, 2, auth)
		must(e)
		if len(rows) != n {
			t.Fatal(len(rows), n)
		}
	}
	get(0)
	_, e = db.Exec(`update thread_revisions set created_at='2026-04-27T00:00:00Z' where id=71`)
	must(e)
	if split {
		get(0)
		_, e = db.Exec(`update thread_checks set checked_at='2026-04-26T00:00:00Z' where thread_id=?`, id)
		must(e)
	}
	get(1)
	var name, ddl string
	must(db.QueryRow(`select name,sql from sqlite_schema where name glob ? order by rowid desc limit 1`, inboxTrig+"*").Scan(&name, &ddl))
	_, e = db.Exec("drop trigger " + name)
	must(e)
	_, e = db.Exec(`update thread_key_summaries set key_text='unattested interval' where thread_revision_id=71`)
	must(e)
	_, e = db.Exec(ddl)
	must(e)
	if _, e = s.NextEmbeddingInbox(ctx, p.RepoID, 1, auth); e == nil {
		t.Fatal("recreated hook silently accepted")
	}
	must(s.ParkEmbeddingInbox(ctx, p.RepoID))
}
func TestInboxLargeSourceBounds(t *testing.T) {
	ctx := t.Context()
	s, p, auth := reviewInboxFixture(t, "title_original")
	id, e := s.UpsertThread(ctx, Thread{RepoID: p.RepoID, GitHubID: "7", Number: 7, Kind: "issue", State: "open", Title: "large", RawJSON: `{}`, LabelsJSON: `[]`, AssigneesJSON: `[]`})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.UpsertDocument(ctx, Document{ThreadID: id, Title: "large", RawText: "seed"})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.DB().Exec(`update documents set raw_text=zeroblob(33554432) where thread_id=?`, id)
	if e != nil {
		t.Fatal(e)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	rows, e := s.NextEmbeddingInbox(ctx, p.RepoID, 128, auth)
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	if e != nil || len(rows) != 0 {
		t.Fatalf("oversize not deferred: %d %v", len(rows), e)
	}
	growth := after.TotalAlloc - before.TotalAlloc
	t.Logf("32MiB disposable source: cumulative Go allocation=%d bytes, targeted admission elapsed=%s", growth, elapsed)
	if growth > 8<<20 {
		t.Fatal("source was materialized", growth)
	}
	var maximum time.Duration
	for i := 0; i < 8; i++ {
		_, e = s.DB().Exec(`update documents set title=? where thread_id=?`, fmt.Sprint(i), id)
		if e != nil {
			t.Fatal(e)
		}
		done := make(chan error, 1)
		go func() { _, err := s.NextEmbeddingInbox(ctx, p.RepoID, 8, auth); done <- err }()
		begin := time.Now()
		e = s.SetAnalyticsState(ctx, "qualification_concurrent_writer", strings.Repeat("a", 8))
		lag := time.Since(begin)
		if lag > maximum {
			maximum = lag
		}
		if e != nil {
			t.Fatal(e)
		}
		if e = <-done; e != nil {
			t.Fatal(e)
		}
	}
	t.Logf("eight concurrent fixture writes, max elapsed %s", maximum)
	if maximum >= 3*time.Second {
		t.Fatal("writer starvation", maximum)
	}
}

func TestInboxCanonicalNodesProofBudgetAndIdentityWake(t *testing.T) {
	ctx := t.Context()
	s, p, auth := reviewInboxFixture(t, "title_original")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	th := Thread{RepoID: p.RepoID, GitHubID: "77", Number: 7, Kind: "issue", State: "open", Title: "authored parent", RawJSON: `{"node_id":"P7"}`, LabelsJSON: `[]`, AssigneesJSON: `[]`}
	var e error
	th.ID, e = s.UpsertThread(ctx, th)
	must(e)
	cm := Comment{ThreadID: th.ID, GitHubID: "8", CommentType: "issue_comment", Body: "scoped text", AuthorLogin: "author", RawJSON: `{"node_id":"C8"}`}
	cm.ID, e = s.UpsertComment(ctx, cm)
	must(e)
	_, e = s.UpsertDocument(ctx, BuildNativeDocument(th, []Comment{cm}, nil, nil))
	must(e)
	_, e = s.DB().Exec(`insert into thread_exclusions values('elsewhere/removed',9,'issue',999,'removed','now','owner_requested','plan');insert into thread_excluded_nodes values('unrelated-node','elsewhere/removed',9)`)
	must(e)
	_, e = s.SeedEmbeddingInbox(ctx, p.RepoID, 32)
	must(e)
	calls := 0
	tr := InboxTransport{Authorize: auth, Fence: func(c context.Context, f func(context.Context) error) error { return f(c) }, Embed: func(context.Context, InboxPolicy, InboxJob) ([]float64, error) { calls++; return []float64{1, 0}, nil }}
	drain := func(want int) {
		t.Helper()
		_, e := s.DrainEmbeddingInbox(ctx, p.RepoID, 4, tr)
		must(e)
		if calls != want {
			t.Fatal("unexpected number of dispatches", calls, want)
		}
	}
	for _, which := range []struct {
		tab    string
		id     int64
		repair string
	}{{"threads", th.ID, th.RawJSON}, {"comments", cm.ID, cm.RawJSON}} {
		for _, bad := range []string{`{"node_id":{}}`, `{"node_id":false}`, `{"node_id":"   "}`, `{"node_id":"a b"}`, `{"node_id":"N","NODE_ID":"X"}`, `{"NODE_ID":"N"}`, `{"node_id":"` + strings.Repeat("x", 513) + `"}`} {
			_, e = s.DB().Exec("update "+which.tab+" set raw_json=? where id=?", bad, which.id)
			must(e)
			drain(0)
		}
		_, e = s.DB().Exec("update "+which.tab+" set raw_json=? where id=?", which.repair, which.id)
		must(e)
	}
	_, e = s.DB().Exec(`update comments set raw_json=? where id=?`, th.RawJSON, cm.ID)
	must(e)
	drain(0)
	_, e = s.DB().Exec(`update comments set raw_json=? where id=?`, cm.RawJSON, cm.ID)
	must(e)
	duplicate := cm
	duplicate.ID = 0
	duplicate.GitHubID = "9"
	duplicate.Body = "second contributor"
	duplicate.ID, e = s.UpsertComment(ctx, duplicate)
	must(e)
	_, e = s.UpsertDocument(ctx, BuildNativeDocument(th, []Comment{cm, duplicate}, nil, nil))
	must(e)
	drain(0)
	_, e = s.DB().Exec(`update comments set raw_json='{"node_id":"C9"}' where id=?`, duplicate.ID)
	must(e)
	_, e = s.DB().Exec(`update comments set raw_json=zeroblob(33554432) where id=?`, cm.ID)
	must(e)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	drain(0)
	runtime.ReadMemStats(&after)
	if after.TotalAlloc-before.TotalAlloc > 8<<20 {
		t.Fatal("oversize identity materialized", after.TotalAlloc-before.TotalAlloc)
	}
	t.Logf("32MiB comment identity with exclusions, Go allocation %d", after.TotalAlloc-before.TotalAlloc)
	_, e = s.DB().Exec(`update comments set raw_json=?,body=zeroblob(33554432) where id=?`, cm.RawJSON, cm.ID)
	must(e)
	drain(0)
	_, e = s.DB().Exec(`update comments set raw_json='{}',body=? where id=?`, cm.Body, cm.ID)
	must(e)
	drain(0)
	_, e = s.DB().Exec(`update comments set raw_json=? where id=?`, cm.RawJSON, cm.ID)
	must(e)
	drain(1)
	drain(1)
}
func TestInboxAdmissionCannotStrandOrdinaryWriter(t *testing.T) {
	ctx := t.Context()
	s, p, auth := reviewInboxFixture(t, "title_original")
	if e := s.WithTx(ctx, func(tx *Store) error {
		v, e := tx.AnalyticsState(ctx, inboxKey("p", p.RepoID))
		if e != nil {
			return e
		}
		for i := int64(10000); i < 11024; i++ {
			if e := tx.SetAnalyticsState(ctx, inboxKey("p", i), v); e != nil {
				return e
			}
		}
		_, e = tx.q().ExecContext(ctx, "delete from analytics_collection_state where name=?", inboxKey("p", p.RepoID))
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if e := s.EnrollEmbeddingInbox(ctx, p, auth); e == nil || !strings.Contains(e.Error(), "subscription limit") {
		t.Fatal("1025th enrollment not refused", e)
	}
}
