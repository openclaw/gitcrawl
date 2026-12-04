package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEmbeddingInboxNativeRestartAndRollback(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "archive.db")
	s, e := Open(ctx, path)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { s.Close() }()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	// Qualify beside an already armed native contract; installing an inbox
	// must not claim a preexisting table ID or replace its trigger bodies.
	_, e = s.EnableRecordEfficiency(ctx, "2026-01-01T00:00:00Z")
	must(e)
	if !s.RecordChecksEnabled() {
		t.Fatal("private split disabled")
	}
	must(s.Close())
	s, e = Open(ctx, path)
	must(e)
	_, e = s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2})
	must(e)
	rid, grant := inboxTestGrant(t, func() *Store { return s })
	allow := true
	auth := func(_ context.Context, _ *Store, p InboxPolicy) error {
		if !allow || p.Repository != "fixture/peer" {
			return errors.New("denied")
		}
		return nil
	}
	p := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "fixture", Dimensions: 2}
	putThread := func(n int) int64 {
		id, e := s.UpsertThread(ctx, Thread{RepoID: rid, GitHubID: fmt.Sprint(n), Number: n, Kind: "issue", State: "open", Title: "example", RawJSON: `{}`, LabelsJSON: "[]", AssigneesJSON: "[]", UpdatedAt: "2026-01-01T00:00:00Z"})
		must(e)
		return id
	}
	put := func(id int64, text string) {
		_, e := s.UpsertDocument(ctx, Document{ThreadID: id, Title: "example", RawText: text, DedupeText: text, UpdatedAt: "2026-01-01T00:00:00Z"})
		must(e)
	}
	id := putThread(3)
	put(id, "first input")
	other := putThread(9)
	must(s.EnrollEmbeddingInbox(ctx, p, auth))
	for i := 0; i < 3; i++ {
		_, e := s.SeedEmbeddingInbox(ctx, rid, 1)
		must(e)
		if i == 0 {
			state, e := s.inboxLoad(ctx, rid)
			must(e)
			if state.Seeded || state.BootstrapNumber != 3 {
				t.Fatal("unexpected bootstrap checkpoint")
			}
			must(s.Close())
			s, e = OpenWritableWithoutMigration(ctx, path)
			must(e)
		}
	}
	next := func(n int) []InboxJob {
		t.Helper()
		j, e := s.NextEmbeddingInbox(ctx, rid, 10, auth)
		must(e)
		if len(j) != n {
			t.Fatalf("jobs=%d want %d", len(j), n)
		}
		return j
	}
	j := next(1)[0]
	if j.Text != "first input" {
		t.Fatal("incorrect input")
	}
	errRollback := errors.New("roll back")
	e = s.WithTx(ctx, func(tx *Store) error {
		_, e := tx.UpsertDocument(ctx, Document{ThreadID: id, RawText: "rolled back"})
		if e != nil {
			return e
		}
		return errRollback
	})
	if !errors.Is(e, errRollback) {
		t.Fatal(e)
	}
	if next(1)[0].Version != j.Version {
		t.Fatal("rolled-back change leaked")
	}
	put(id, "second input")
	if e := s.SettleEmbeddingInbox(ctx, j, []float64{1, 0}, auth); !errors.Is(e, ErrInboxStale) {
		t.Fatal("stale reply", e)
	}
	j = next(1)[0]
	must(s.Close())
	s, e = Open(ctx, path)
	must(e)
	same := next(1)[0]
	if same.Version != j.Version || same.Hash != j.Hash {
		t.Fatal("source changed on restart")
	}
	allow = false
	if e = s.SettleEmbeddingInbox(ctx, same, []float64{1, 0}, auth); e == nil {
		t.Fatal("egress withdrawal ignored")
	}
	allow = true
	grant(time.Now().Add(-time.Hour))
	if _, e = s.NextEmbeddingInbox(ctx, rid, 10, auth); e == nil {
		t.Fatal("expired grant accepted")
	}
	grant(time.Now().UTC())
	fenced := false
	calls := 0
	tr := InboxTransport{Authorize: auth, Fence: func(c context.Context, fn func(context.Context) error) error {
		fenced = true
		defer func() { fenced = false }()
		return fn(c)
	}, Embed: func(c context.Context, p InboxPolicy, job InboxJob) ([]float64, error) {
		if !fenced || job.Text != "second input" {
			t.Fatal("unguarded or wrong input")
		}
		calls++
		return []float64{1, 0}, nil
	}}
	nrun, e := s.DrainEmbeddingInbox(ctx, rid, 4, tr)
	must(e)
	if nrun != 1 || calls != 1 {
		t.Fatal("dispatch count", nrun, calls)
	}
	v, e := s.AnalyticsState(ctx, fmt.Sprintf("%sr:%d:%d", inboxPrefix, rid, id))
	must(e)
	var receipt InboxJob
	must(json.Unmarshal([]byte(v), &receipt))
	if receipt.Version != same.Version || receipt.Hash != same.Hash || receipt.Text != "" {
		t.Fatal("settlement receipt mismatch")
	}
	if n, e := s.DrainEmbeddingInbox(ctx, rid, 4, tr); e != nil || n != 0 || calls != 1 {
		t.Fatal("idle called provider", n, e)
	}
	next(0)
	if !errors.Is(s.SettleEmbeddingInbox(ctx, same, []float64{1, 0}, auth), ErrInboxStale) {
		t.Fatal("duplicate settlement")
	}
	_, e = s.DB().Exec(`update documents set updated_at='new' where thread_id=?`, id)
	must(e)
	next(0)
	// A thread-only update before native document hydration must not dispatch
	// the old document under the new parent version.
	_, e = s.DB().Exec(`update threads set title='new parent' where id=?`, id)
	must(e)
	next(0)
	_, e = s.DB().Exec(`update documents set title='new parent' where thread_id=?`, id)
	must(e)
	next(0)
	put(other, "late document")
	j = next(1)[0]
	if j.ThreadID != other {
		t.Fatal("waiting input did not wake")
	}
	_, e = s.DB().Exec(`delete from threads where id=?`, other)
	must(e)
	if !errors.Is(s.SettleEmbeddingInbox(ctx, j, []float64{1, 0}, auth), ErrInboxStale) {
		t.Fatal("deleted source accepted")
	}
	next(0)
	// Fresh snapshot cursors identify exact source versions; replay the same
	// interval, reject a future cursor, and detect the retention floor.
	c := InboxChangeCursor{Epoch: same.Epoch}
	one, c1, e := s.ReadEmbeddingInboxChanges(ctx, rid, c, 1, auth)
	must(e)
	again, c2, e := s.ReadEmbeddingInboxChanges(ctx, rid, c, 1, auth)
	must(e)
	if len(one) != 1 || len(again) != 1 || one[0].Seq != again[0].Seq || c1 != c2 {
		t.Fatal("journal replay mismatch")
	}
	bad := InboxChangeCursor{Epoch: same.Epoch, Through: 1000000}
	if _, _, e = s.ReadEmbeddingInboxChanges(ctx, rid, bad, 1, auth); !errors.Is(e, ErrInboxStale) {
		t.Fatal("future cursor accepted")
	}
	// Portable rewrite strips the inbox hooks before mutating the copy. Keep H
	// unmodified and prove no private key, trigger or receipt survives export.
	copyPath := filepath.Join(t.TempDir(), "portable.db")
	_, e = s.DB().Exec(`vacuum into ?`, copyPath)
	must(e)
	copyDB, e := OpenWritableWithoutMigration(ctx, copyPath)
	must(e)
	_, e = copyDB.PrunePortablePayloads(ctx, PortablePruneOptions{})
	must(e)
	var visible int
	must(copyDB.DB().QueryRow(`select count(*) from sqlite_schema where name glob ? or name='analytics_collection_state'`, inboxTrig+"*").Scan(&visible))
	must(copyDB.Close())
	if visible != 0 {
		t.Fatal("portable inbox custody survived")
	}
	var evt int
	must(s.DB().QueryRow(`select count(*) from analytics_collection_state where name glob ? and json_extract(value,'$.table')='thread_vectors' and json_extract(value,'$.number')=3`, inboxKey("e", rid)+":*").Scan(&evt))
	if evt != 1 {
		t.Fatal("missing or repeated vector source event", evt)
	}
	// Stored old vector must be reused even if a source-side event touched a
	// different input representation. No new paid call and no full backfill.
	_, e = s.DB().Exec(`update documents set dedupe_text='new comparison text' where thread_id=?`, id)
	must(e)
	next(0)
	if calls != 1 {
		t.Fatal(calls)
	}
	// Rolling a source mutation back rolls back its vector/source keys as well.
	countEvents := func() int {
		var n int
		must(s.DB().QueryRow(`select count(*) from analytics_collection_state where name glob ?`, inboxKey("e", rid)+":*").Scan(&n))
		return n
	}
	b := countEvents()
	e = s.WithTx(ctx, func(tx *Store) error {
		if _, e := tx.q().ExecContext(ctx, `update documents set raw_text='discard' where thread_id=?`, id); e != nil {
			return e
		}
		return errRollback
	})
	if !errors.Is(e, errRollback) || countEvents() != b {
		t.Fatal("uncommitted source journal")
	}
	// Generate only fixture deltas, then verify bounded pruning and explicit gap.
	must(s.WithTx(ctx, func(tx *Store) error {
		for i := 0; i < 1030; i++ {
			if _, e := tx.q().ExecContext(ctx, `update documents set dedupe_text=? where thread_id=?`, fmt.Sprint(i), id); e != nil {
				return e
			}
		}
		return nil
	}))
	if countEvents() != 1024 {
		t.Fatal("unbounded journal", countEvents())
	}
	if _, _, e = s.ReadEmbeddingInboxChanges(ctx, rid, c, 1, auth); !errors.Is(e, ErrInboxStale) {
		t.Fatal("pruned interval accepted")
	}
	next(0)
	must(s.ParkEmbeddingInbox(ctx, rid))
	if _, e = s.NextEmbeddingInbox(ctx, rid, 1, auth); e == nil {
		t.Fatal("parked inbox readable")
	}
	if e = s.EnrollEmbeddingInbox(ctx, p, auth); e == nil {
		t.Fatal("park gap ignored")
	}
	var n int
	must(s.DB().QueryRow(`select count(*) from thread_vectors where thread_id=?`, id).Scan(&n))
	if n != 1 {
		t.Fatal("rollback lost vector")
	}
	put(id, "legacy after rollback")
}

func inboxTestGrant(t *testing.T, owner func() *Store) (int64, func(time.Time)) {
	t.Helper()
	ctx := t.Context()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	repo := Repository{Owner: "fixture", Name: "peer", FullName: "fixture/peer", GitHubRepoID: "22", RawJSON: `{"id":22,"node_id":"R22","full_name":"fixture/peer","name":"peer","private":false,"visibility":"public","owner":{"id":7,"type":"Organization","login":"fixture"}}`}
	rid, e := owner().UpsertRepository(ctx, repo)
	must(e)
	metadata := []map[string]string{{"github_repo_id": "22", "node_id": "R22", "full_name": "fixture/peer", "visibility": "public", "membership": "public_org"}}
	bound, _ := json.Marshal(metadata)
	must(owner().SetAnalyticsState(ctx, "org_watch_bindings_v1:fixture", string(bound)))
	grant := func(now time.Time) {
		g, _ := json.Marshal(map[string]any{"complete": true, "schema": "gitcrawl.org-public-grants.v1", "org_id": "7", "org_login": "fixture", "generation": "1", "observed_at": now.Format(time.RFC3339Nano), "expires_at": now.Add(3 * time.Minute).Format(time.RFC3339Nano), "repositories": metadata})
		must(owner().SetAnalyticsState(ctx, "org_watch_public_v1:fixture", string(g)))
	}
	grant(time.Now().UTC())
	return rid, grant
}

func TestInboxSummaryWaitExclusionAndGap(t *testing.T) {
	ctx := t.Context()
	s, openErr := Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer s.Close()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, e := s.EnableRecordEfficiency(ctx, "2026-01-01T00:00:00Z")
	must(e)
	_, e = s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 2})
	must(e)
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	p := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "llm_key_summary", Model: "fixture", Dimensions: 2}
	auth := func(context.Context, *Store, InboxPolicy) error { return nil }
	must(s.EnrollEmbeddingInbox(ctx, p, auth))
	id, e := s.UpsertThread(ctx, Thread{RepoID: rid, GitHubID: "17", Number: 17, Kind: "issue", State: "open", Title: "qualified summary", RawJSON: "{}", LabelsJSON: "[]", AssigneesJSON: "[]", UpdatedAtGitHub: "2026-04-26T00:00:00Z", UpdatedAt: "2026-04-26T00:00:00Z"})
	must(e)
	_, e = s.UpsertDocument(ctx, Document{ThreadID: id, Title: "qualified summary", RawText: "sample"})
	must(e)
	src := "threads"
	if s.hasTable(ctx, "record_efficiency_state") {
		src = "threads_current"
	}
	var seq int64
	must(s.DB().QueryRow("select evidence_observation_sequence from "+src+" where id=?", id).Scan(&seq))
	get := func(n int) []InboxJob {
		t.Helper()
		j, e := s.NextEmbeddingInbox(ctx, rid, 10, auth)
		must(e)
		if len(j) != n {
			t.Fatalf("jobs=%d want %d", len(j), n)
		}
		return j
	}
	get(0)
	var waiting string
	must(s.DB().QueryRow(`select value from analytics_collection_state where name=?`, fmt.Sprintf("%sw:%d:%d", inboxPrefix, rid, id)).Scan(&waiting))
	_, e = s.DB().Exec(`insert into thread_revisions(id,thread_id,source_updated_at,content_hash,title_hash,body_hash,labels_hash,created_at,observation_sequence) values(1,?,'2026-04-26T00:00:00Z','hash','title','body','labels','2026-04-26T00:00:00Z',?)`, id, seq)
	must(e)
	get(0)
	_, e = s.DB().Exec(`insert into thread_key_summaries(thread_revision_id,summary_kind,prompt_version,provider,model,input_hash,output_hash,key_text,created_at) values(1,'llm_key_summary','v1','openai','summary','input','out','current summary','2026-04-26T00:01:00Z')`)
	must(e)
	j := get(1)[0]
	if j.Text != "title: qualified summary\n\nkey_summary:\ncurrent summary" {
		t.Fatal("incorrect native summary input")
	}
	_, e = s.DB().Exec(`insert into thread_exclusions(repository,number,kind,original_thread_id,github_id,excluded_at,reason,plan_id) values('fixture/peer',17,'issue',?,'17','now','owner_requested','fixture')`, id)
	must(e)
	if !errors.Is(s.RevalidateEmbeddingInbox(ctx, j, auth), ErrInboxStale) {
		t.Fatal("exclusion did not block dispatch")
	}
	get(0)
	_, e = s.DB().Exec(`delete from thread_exclusions where repository='fixture/peer' and number=17`)
	must(e)
	get(1)
	_, e = s.DB().Exec("drop trigger " + inboxTrig + "documents_new")
	must(e)
	if _, e = s.NextEmbeddingInbox(ctx, rid, 1, auth); e == nil {
		t.Fatal("missing hook silently accepted")
	}
}

func TestInboxIndexedIdleAndSelectedSource(t *testing.T) {
	ctx := t.Context()
	s, e := Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	_, e = s.EnableRecordEfficiency(ctx, "2026-01-01T00:00:00Z")
	if e != nil {
		t.Fatal(e)
	}
	check := func(query string, args ...any) string {
		t.Helper()
		rows, e := s.DB().Query("explain query plan "+query, args...)
		if e != nil {
			t.Fatal(e)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if e = rows.Scan(&id, &parent, &unused, &detail); e != nil {
				t.Fatal(e)
			}
			lines = append(lines, detail)
		}
		if e = rows.Err(); e != nil {
			t.Fatal(e)
		}
		return strings.Join(lines, "\n")
	}
	idle := check(`select value from analytics_collection_state where name glob ? order by name limit ?`, inboxKey("q", 1)+":*", 8)
	if !strings.Contains(idle, "name>? AND name<?") || strings.Contains(idle, "SCAN ") {
		t.Fatal(idle)
	}
	rec := &queryRecorder{dbQueries: s.q()}
	r := *s
	r.queries = rec
	_, e = r.ListEmbeddingTasks(ctx, EmbeddingTaskOptions{RepoID: 1, Number: 17, Force: true, Basis: "title_original", Model: "fixture"})
	if e != nil {
		t.Fatal(e)
	}
	for _, q := range rec.recorded {
		if !strings.Contains(q.query, "existing_hash") {
			continue
		}
		plan := check(q.query, q.args...)
		t.Log("selected candidate plan:\n" + plan)
		if !strings.Contains(plan, "idx_threads_repo_number (repo_id=? AND number=?)") || (strings.Contains(plan, "idx_threads_repo_number (repo_id=?)") || strings.Contains(plan, "idx_threads_repo_embed_order (repo_id=?)")) || strings.Contains(plan, "SCAN t\n") {
			t.Fatal(plan)
		}
		return
	}
	t.Fatal("missing numbered plan")
}
