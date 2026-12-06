package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestRecentIncrementalUsesRealBothLaneReads(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	now := time.Now().UTC()
	through := now.Add(-2 * time.Hour).Format(time.RFC3339Nano)
	p := orgNewSlice(sliceRepo, now.Add(-24*time.Hour).Format(time.RFC3339Nano))
	p.Through = through
	p.Started = ""
	p.Lanes = [2]orgSliceLane{{Members: 6, Total: 6}, {Members: 1, Total: 1}}
	ctx := t.Context()
	if e := s.WithTx(ctx, func(tx *store.Store) error {
		if e := tx.SaveAnalyticsCoverage(ctx, sliceRepo.FullName, through, 6, 1); e != nil {
			return e
		}
		if e := tx.SetAnalyticsCoverageComplete(ctx, sliceRepo.FullName, true); e != nil {
			return e
		}
		if e := tx.SetAnalyticsState(ctx, "core_baseline_verified:"+sliceRepo.FullName, "1"); e != nil {
			return e
		}
		return p.save(ctx, tx)
	}); e != nil {
		t.Fatal(e)
	}
	f := witnessFixture{&sliceFixture{t: t}}
	c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}}).OrgExpansionClient()
	w := &orgWatch{org: "example", orgID: 42, expansion: c}
	bound, stop := context.WithTimeout(gh.WithOrgID(gh.WithOrgRepository(ctx, sliceRepo), 42), 20*time.Second)
	defer stop()
	app := New()
	var out bytes.Buffer
	app.Stderr = &out
	if e := app.finishRecentOrgIncremental(bound, s, w, sliceRepo, &orgHistoryAttempt{}); e != nil {
		t.Fatal(e)
	}
	raw, e := orgSchedulerState(ctx, s, sliceRepo)
	var got orgSliceState
	json.Unmarshal([]byte(raw), &got)
	recent, e := s.RecentOrgThrough(ctx, sliceRepo.FullName, got.Through)
	if e != nil || !recent || got.Through == through || f.confirmations < 4 || !bytes.Contains(out.Bytes(), []byte("native_recent_incremental")) {
		t.Fatal("no newly verified interval", got.Through, f.confirmations, recent, e, out.String())
	}
	before := f.confirmations
	if e := app.finishRecentOrgIncremental(bound, s, w, sliceRepo, &orgHistoryAttempt{}); e != nil || f.confirmations != before {
		t.Fatal("repeated current provider work", e, f.confirmations)
	}
}

func TestRecentIncrementalCanResumeOnlyAnOldCompletePredecessorAndOneDrainedLane(t *testing.T) {
	now := time.Now().UTC()
	r := sliceRepo
	g := now.Add(-4 * time.Hour).Format(time.RFC3339Nano)
	through := now.Add(-3 * time.Hour).Format(time.RFC3339Nano)
	p := orgNewSlice(r, g)
	p.Started = now.Add(-time.Hour).Format(time.RFC3339Nano)
	p.Through = through
	p.PriorVerified = &orgVerifiedHistoryPredecessor{g, through}
	p.Lanes[0] = orgSliceLane{Done: true, End: true, Members: 3, Total: 3}
	p.Lanes[1] = orgSliceLane{Members: 17, Total: 17}
	p.Next = 1
	check := func(v orgSliceState, want bool) {
		t.Helper()
		b, e := json.Marshal(v)
		if e != nil || resumableClusterIncremental(string(b), r, through, now) != want {
			t.Fatal("unexpected short-refresh selection", v, e)
		}
	}
	check(p, true)
	b, _ := json.Marshal(p)
	var m map[string]json.RawMessage
	if json.Unmarshal(b, &m) != nil {
		t.Fatal("fixture")
	}
	for _, lanes := range []string{`[{"done":true,"end":true,"total":3,"members":3}]`, `[{"done":true,"end":true,"total":3,"members":3},null]`, `[{"done":true,"end":true,"total":3,"members":3},{"total":0}]`, `[{"done":true,"end":true,"total":3,"members":3},{"members":0}]`, `[{"done":true,"end":true,"total":3,"members":3},{"total":0,"members":0},{"total":0,"members":0}]`} {
		m["lanes"] = json.RawMessage(lanes)
		raw, _ := json.Marshal(m)
		if resumableClusterIncremental(string(raw), r, through, now) {
			t.Fatal("incomplete saved lane representation was promoted", lanes)
		}
	}
	mismatch := store.OrgClusterCoverageCandidate{Through: g, Complete: true}
	if !eligibleClusterRefresh(string(b), r, through, mismatch, now) {
		t.Fatal("independently advanced verified watermark lost the original scheduling rule")
	}
	mismatch.Complete = false
	if eligibleClusterRefresh(string(b), r, through, mismatch, now) {
		t.Fatal("unverified candidate accepted a different predecessor watermark")
	}
	for _, mutate := range []func(*orgSliceState){func(v *orgSliceState) { v.PriorVerified = nil }, func(v *orgSliceState) { v.PriorVerified = &orgVerifiedHistoryPredecessor{"different", through} }, func(v *orgSliceState) { v.Through = "" }, func(v *orgSliceState) { v.Started = now.Format(time.RFC3339Nano) }, func(v *orgSliceState) { v.Scanned = g }, func(v *orgSliceState) { v.Fixed = &orgFixedHistory{} }, func(v *orgSliceState) { v.Lanes[1].Owed = 1 }, func(v *orgSliceState) { v.Lanes[1].Pending = []int{3} }, func(v *orgSliceState) { v.Lanes[1].Members-- }, func(v *orgSliceState) { v.Lanes[0].Done = false }, func(v *orgSliceState) { v.Repo.ID++ }, func(v *orgSliceState) { v.Started = g }} {
		v := p
		mutate(&v)
		check(v, false)
	}
}

func TestRecentIncrementalPlanResumesDrainedPeerAndKeepsVerifiedRefresh(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "mixed.db"))
	defer s.Close()
	ctx := context.WithValue(t.Context(), orgRecentMaintenanceKey{}, true)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, e := s.DB().Exec(`create table if not exists cluster_candidate_selection(repo_id integer primary key)`)
	must(e)
	now := time.Now().UTC()
	through := now.Add(-2 * time.Hour).Format(time.RFC3339Nano)
	r := sliceRepo
	rid, e := s.UpsertRepository(ctx, store.Repository{Owner: "example", Name: "project", FullName: r.FullName, GitHubRepoID: "17", RawJSON: `{"id":17,"node_id":"R_17","name":"project","full_name":"example/project","private":false,"visibility":"public","owner":{"id":42,"login":"example","type":"Organization"}}`, UpdatedAt: through})
	must(e)
	tid, e := s.UpsertThread(ctx, store.Thread{RepoID: rid, Number: 1, GitHubID: "1", Kind: "issue", State: "open", Title: "fixture", ContentHash: "body", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: `{"node_id":"I1"}`, UpdatedAt: through})
	must(e)
	must(s.UpsertThreadVector(ctx, store.ThreadVector{ThreadID: tid, Basis: "title_original", Model: "fixture", ContentHash: "h", Dimensions: 2, Vector: []float64{1, 0}}))
	en, _ := json.Marshal(map[string]any{"Policy": store.InboxPolicy{RepoID: rid, ProviderID: "17", NodeID: r.NodeID, Repository: r.FullName, Basis: "title_original", Model: "fixture", Dimensions: 2}})
	must(s.SetAnalyticsState(ctx, fmt.Sprintf("native_embed_inbox_v1:p:%d", rid), string(en)))
	must(s.SaveAnalyticsCoverage(ctx, r.FullName, through, 6, 1))
	p := orgNewSlice(r, now.Add(-4*time.Hour).Format(time.RFC3339Nano))
	p.Through = through
	p.Started = now.Add(-time.Hour).Format(time.RFC3339Nano)
	p.PriorVerified = &orgVerifiedHistoryPredecessor{p.Generation, through}
	p.Next = 1
	p.Lanes = [2]orgSliceLane{{Done: true, End: true, Members: 6, Total: 6}, {Members: 1, Total: 1}}
	must(s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }))
	plan := func() {
		t.Helper()
		mix, e := planOrgHistoryMix(ctx, s, "test-cluster-warm", []gh.OrgRepository{r}, 0)
		if e != nil || mix == nil || !mix.delayed[r.ID] || mix.shortRefresh != r.ID {
			t.Fatal("ordinary maintenance rotation omitted the peer", mix, e)
		}
	}
	must(s.SetAnalyticsCoverageComplete(ctx, r.FullName, false))
	must(s.SetAnalyticsState(ctx, "core_baseline_verified:"+r.FullName, "0"))
	plan()
	f := witnessFixture{&sliceFixture{t: t}}
	c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}}).OrgExpansionClient()
	w := &orgWatch{org: "example", orgID: 42, expansion: c}
	app := New()
	app.Stderr = &bytes.Buffer{}
	bound, stop := context.WithTimeout(gh.WithOrgID(gh.WithOrgRepository(ctx, r), 42), 20*time.Second)
	defer stop()
	must(app.finishRecentOrgIncremental(bound, s, w, r, &orgHistoryAttempt{}))
	raw, e := orgSchedulerState(ctx, s, r)
	must(e)
	var after orgSliceState
	must(json.Unmarshal([]byte(raw), &after))
	recent, e := s.RecentOrgThrough(ctx, r.FullName, after.Through)
	must(e)
	if !recent || after.Through == through || f.confirmations < 4 {
		t.Fatal("partial source did not complete genuine discovery and fresh coverage", after.Through, f.confirmations)
	}
	// The already-verified delayed path historically permits independently
	// advanced scheduler and coverage watermarks.
	must(s.SaveAnalyticsCoverage(ctx, r.FullName, through, 6, 1))
	must(s.SetAnalyticsCoverageComplete(ctx, r.FullName, true))
	must(s.SetAnalyticsState(ctx, "core_baseline_verified:"+r.FullName, "1"))
	plan()
}
