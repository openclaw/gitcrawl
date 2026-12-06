package store

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

func TestDelayedCoverageRequiresVerifiedConfiguredOpenVector(t *testing.T) {
	ctx := t.Context()
	s, e := Open(ctx, filepath.Join(t.TempDir(), "actual.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	must(s.ensureClusterCandidateGenerationSchema(ctx))
	id, _ := inboxTestGrant(t, func() *Store { return s })
	repo := "fixture/peer"
	through := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
	must(s.SaveAnalyticsCoverage(ctx, repo, through, 1, 0))
	must(s.SetAnalyticsCoverageComplete(ctx, repo, true))
	must(s.SetAnalyticsState(ctx, "core_baseline_verified:"+repo, "1"))
	en := inboxEnrollment{Policy: InboxPolicy{RepoID: id, ProviderID: "22", NodeID: "R22", Repository: repo, Basis: "title_original", Model: "wanted", Dimensions: 2}}
	b, _ := json.Marshal(en)
	must(s.SetAnalyticsState(ctx, inboxKey("p", id), string(b)))
	tid, e := s.UpsertThread(ctx, Thread{RepoID: id, Number: 1, GitHubID: "1", Kind: "issue", State: "open", Title: "fixture", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: `{"node_id":"I1"}`, UpdatedAt: through, ContentHash: "body"})
	must(e)
	add := func(model string) {
		must(s.UpsertThreadVector(ctx, ThreadVector{ThreadID: tid, Basis: "title_original", Model: model, ContentHash: "input", Dimensions: 2, Vector: []float64{1, 0}}))
	}
	check := func(want bool) {
		t.Helper()
		got, e := s.OrgClusterCoverageCandidates(ctx, []int64{22})
		if e != nil || got[22].Complete != want {
			t.Fatal("wrong eligibility", want, got, e)
		}
	}
	add("unrelated")
	check(false)
	add("wanted")
	check(true)
	en.Policy.Basis = "dedupe_text"
	b, _ = json.Marshal(en)
	must(s.SetAnalyticsState(ctx, inboxKey("p", id), string(b)))
	must(s.UpsertThreadVector(ctx, ThreadVector{ThreadID: tid, Basis: "dedupe_text", Model: "wanted", ContentHash: "other-basis", Dimensions: 2, Vector: []float64{1, 0}}))
	check(false)
	en.Policy.Basis = "title_original"
	en.Policy.IncludeClosed = true
	b, _ = json.Marshal(en)
	must(s.SetAnalyticsState(ctx, inboxKey("p", id), string(b)))
	check(false)
	en.Policy.IncludeClosed = false
	b, _ = json.Marshal(en)
	must(s.SetAnalyticsState(ctx, inboxKey("p", id), string(b)))
	check(true)
	must(s.SetAnalyticsState(ctx, "core_baseline_verified:"+repo, "0"))
	check(false)
	must(s.SetAnalyticsCoverageComplete(ctx, repo, false))
	hints, e := s.OrgClusterCoverageCandidates(ctx, []int64{22})
	must(e)
	if h, ok := hints[22]; !ok || h.Complete || h.Through != through {
		t.Fatal("incomplete current scope lost its predecessor hint", h, ok)
	}
	must(s.SetAnalyticsCoverageComplete(ctx, repo, true))
	must(s.SetAnalyticsState(ctx, "core_baseline_verified:"+repo, "1"))
	_, e = s.DB().Exec("insert into thread_exclusions values (?,1,'issue',0,'reviewed','now','owner_requested','fixture')", repo)
	must(e)
	check(false)
}
