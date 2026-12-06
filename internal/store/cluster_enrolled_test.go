package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestEnrolledNativeClusterFirstGenerationReplayAndProtectedSplit(t *testing.T) {
	ctx := t.Context()
	s, e := Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	require := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	now := time.Now().UTC()
	at := now.Add(-time.Second).Format(time.RFC3339Nano)
	// The first source enrollment must initialize generation tables before pinning its cookie.
	_, e = s.EnableRecordEfficiency(ctx, at)
	require(e)
	_, e = s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4})
	require(e)
	rid, grant := inboxTestGrant(t, func() *Store { return s })
	policy := InboxPolicy{RepoID: rid, OrgID: "7", ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "fixture-scoped", Dimensions: 2}
	require(s.EnrollEmbeddingInbox(ctx, policy, func(context.Context, *Store, InboxPolicy) error { return nil }))
	en, e := s.inboxLoad(ctx, rid)
	require(e)
	ids := []int64{}
	for i := 1; i <= 4; i++ {
		title := fmt.Sprintf("fixture %d", i)
		t0 := Thread{RepoID: rid, Number: i, GitHubID: fmt.Sprint(i), Title: title, Kind: "issue", State: "open", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: fmt.Sprintf(`{"node_id":"I%d"}`, i), ContentHash: title, UpdatedAt: at, UpdatedAtGitHub: at}
		id, e := s.UpsertThread(ctx, t0)
		require(e)
		ids = append(ids, id)
		t0.ID = id
		doc := BuildNativeDocument(t0, nil, nil, nil)
		_, e = s.UpsertDocument(ctx, doc)
		require(e)
		v := embeddingContentHash(policy.Basis, policy.Model, doc.RawText)
		require(s.UpsertThreadVector(ctx, ThreadVector{ThreadID: id, Basis: policy.Basis, Model: policy.Model, Dimensions: 2, ContentHash: v, Backend: "openai", Vector: []float64{1, float64(i)}}))
		job := InboxJob{RepoID: rid, ThreadID: id, Number: int64(i), Kind: "issue", ProviderThreadID: fmt.Sprint(i), Epoch: en.Epoch, Version: fmt.Sprint(i), Hash: v}
		js, _ := json.Marshal(job)
		require(s.SetAnalyticsState(ctx, fmt.Sprintf("native_embed_inbox_v1:r:%d:%d", rid, id), string(js)))
	}
	// These are settled fixture master rows, matching a completed source job.
	_, e = s.DB().Exec("delete from analytics_collection_state where name glob ?", fmt.Sprintf("native_embed_inbox_v1:q:%d:*", rid))
	require(e)
	s.DB().SetMaxOpenConns(1)
	bound, cancel := context.WithTimeout(ctx, 2*time.Second)
	require(s.WithTx(bound, func(tx *Store) error {
		if _, e := tx.ListThreadVectorsFiltered(bound, ThreadVectorQuery{RepoID: rid, Model: policy.Model, Basis: policy.Basis}); e != nil {
			return e
		}
		_, e := tx.ThreadsByIDs(bound, rid, ids)
		return e
	}))
	cancel()
	require(s.SaveAnalyticsCoverage(ctx, policy.Repository, at, 4, 0))
	require(s.SetAnalyticsCoverageComplete(ctx, policy.Repository, true))
	require(s.SetAnalyticsState(ctx, "core_baseline_verified:"+policy.Repository, "1"))
	ck, _ := json.Marshal(map[string]any{"repository": map[string]any{"ID": 22, "NodeID": "R22", "FullName": policy.Repository}, "through": at, "lanes": []map[string]int{{"members": 4, "total": 4}, {"members": 0, "total": 0}}})
	require(s.SetAnalyticsState(ctx, "org_watch_slice_v1:22", string(ck)))
	consumer, e := ParseClusterConsumerPolicy([]byte(`{"format":"gitcrawl.embedding.exclusions.v1","dataset":"gitcrawl/history/threads","excluded_thread_ids":[]}`))
	require(e)
	consumer.Physical = "fixture"
	load := func(*Store) (ClusterConsumerPolicy, error) { return consumer, nil }
	admitted := func(alg string) EnrolledClusterAdmission {
		t.Helper()
		v, e := s.ReadEnrolledClusterAdmission(ctx, rid, policy.Model, policy.Basis, alg, consumer)
		require(e)
		return v
	}
	if _, e = s.SavePartialDurableClusters(ctx, rid, []DurableClusterInput{candidateInput("legacy", ids[0])}); e != ErrQualifiedClusterAuthority {
		t.Fatal("unprepared enrolled writer reached legacy storage", e)
	}
	own, prior, e := s.EnrolledClusterOwner(ctx, rid, policy.Model, policy.Basis)
	if e != nil || !own || !prior {
		t.Fatal(own, prior, e)
	}
	// A published source already in local custody remains clusterable offline.
	// The same recorded grant must still refuse an actual network dispatch.
	grant(now.Add(-20 * time.Minute))
	if e = s.inboxCheck(ctx, policy, func(context.Context, *Store, InboxPolicy) error { return nil }); e == nil {
		t.Fatal("expired grant permitted model transfer")
	}
	_, e = s.DB().Exec("insert into thread_exclusions values(?,999,'issue',777,'purged',?,'owner_requested','fixture')", policy.Repository, at)
	require(e)
	if _, e = s.ReadEnrolledClusterAdmission(ctx, rid, policy.Model, policy.Basis, "owner-excluded", consumer); !errors.Is(e, ErrUnreadyClusterSource) {
		t.Fatal("purged excluded number became full source coverage", e)
	}
	_, e = s.DB().Exec("delete from thread_exclusions where repository=? and number=999", policy.Repository)
	require(e)
	matched, preview, e := s.EnrolledClusterOwner(ctx, rid, "alternative-model", policy.Basis)
	require(e)
	if matched || !preview {
		t.Fatal("alternate model bypassed consumer preview before first generation")
	}
	proof := admitted("first")
	if len(proof.Selected) != 4 {
		t.Fatal(proof)
	}
	first := []DurableClusterInput{candidateInput("original-pair", ids[0], ids[1]), candidateInput("third", ids[2]), candidateInput("fourth", ids[3])}
	a, e := s.PublishEnrolledClusters(ctx, proof, first, true, load)
	require(e)
	if a.GenerationID <= 0 || a.ComputedMembers != 4 || a.Scope.Mode != "full-native" {
		t.Fatal(a)
	}
	again, e := s.PublishEnrolledClusters(ctx, proof, first, true, load)
	require(e)
	if a.GenerationID != again.GenerationID || again.ClusterCount != a.ClusterCount || again.RunID != a.RunID {
		t.Fatal("unchanged graph produced different output", a, again)
	}
	var groupID int64
	require(s.DB().QueryRow("select id from cluster_groups where repo_id=? and stable_key='original-pair'", rid).Scan(&groupID))
	read, e := s.ClusterReadSelection(ctx, rid, ClusterSourceDurable)
	require(e)
	if read.ClusterScope == nil || read.ClusterScope.RunID != strconv.FormatInt(a.RunID, 10) {
		t.Fatal("normal durable read missed initial generation", read)
	}
	if _, e = s.SavePartialDurableClusters(ctx, rid, first); e != ErrQualifiedClusterAuthority {
		t.Fatal("legacy computation could overwrite an elected publisher", e)
	}
	before, e := s.ClusterQuarantineRowHash(ctx, rid, []int64{groupID})
	require(e)
	split := []DurableClusterInput{candidateInput("first", ids[0]), candidateInput("second", ids[1]), candidateInput("third", ids[2]), candidateInput("fourth", ids[3])}
	narrow, e := ParseClusterConsumerPolicy([]byte(fmt.Sprintf(`{"format":"gitcrawl.embedding.exclusions.v1","dataset":"gitcrawl/history/threads","excluded_thread_ids":[%q]}`, strconv.FormatInt(ids[0], 10))))
	require(e)
	permitted, e := s.ClusterPreviewMembers(ctx, rid, policy.Repository, false, narrow)
	require(e)
	if permitted[ids[0]] || len(permitted) != 3 {
		t.Fatal("excluded member entered computed-only aggregate", permitted)
	}
	union := narrow.Including(consumer)
	if !union.Excluded[ids[0]] {
		t.Fatal("empty optional file removed the producer's exclusion")
	}
	next := admitted("split")
	calls := 0
	if _, e = s.PublishEnrolledClusters(ctx, next, split, true, func(*Store) (ClusterConsumerPolicy, error) {
		calls++
		if calls == 1 {
			return consumer, nil
		}
		return narrow, nil
	}); e == nil {
		t.Fatal("late consumer withdrawal allowed publication")
	}
	g, run, e := s.ClusterDisplaySelection(ctx, rid)
	require(e)
	if g != a.GenerationID || run != a.RunID {
		t.Fatal("late withdrawal changed previous selection", g, run)
	}
	b, e := s.PublishEnrolledClusters(ctx, next, split, true, load)
	require(e)
	if b.GenerationID <= a.GenerationID || b.Scope.Quarantine == nil || b.Scope.Population.IdentityQuarantined == nil || *b.Scope.Population.IdentityQuarantined != 2 || b.Scope.Population.Published == nil || *b.Scope.Population.Published != 2 {
		t.Fatal("incorrect quarantined subset", b)
	}
	after, e := s.ClusterQuarantineRowHash(ctx, rid, []int64{groupID})
	require(e)
	if after != before {
		t.Fatal("prior durable identity changed")
	}
	kept, e := s.AnalyticsState(ctx, "org_cluster_identity_protection_v1:"+strconv.FormatInt(rid, 10))
	require(e)
	if !strings.Contains(kept, fmt.Sprintf("%q", strconv.FormatInt(groupID, 10))) {
		t.Fatal("protection not retained")
	}
	old, e := s.RollbackClusterCandidateGeneration(ctx, rid)
	require(e)
	if old.ID != a.GenerationID {
		t.Fatal(old.ID)
	}
	replay, e := s.PublishEnrolledClusters(ctx, next, split, true, load)
	require(e)
	if replay.SelectedGenerationID != a.GenerationID || replay.GenerationID != b.GenerationID || replay.RunID != b.RunID {
		t.Fatal("unchanged run undid selection rollback", replay)
	}
	masked := consumer
	masked.Excluded = map[int64]bool{ids[0]: true}
	if _, e = s.PublishEnrolledClusters(ctx, next, split, true, func(*Store) (ClusterConsumerPolicy, error) { return masked, nil }); e == nil {
		t.Fatal("current consumer hold ignored")
	}
	// Changing the physical owner or policy must never enter the graph
	// refresh, even when the reported journal generation is the same.
	refreshCalls := 0
	sentinel := errors.New("checked fresh exact graph")
	refresh := func(current EnrolledClusterAdmission, graph *EnrolledClusterGraph) ([]DurableClusterInput, error) {
		refreshCalls++
		if len(graph.Vectors) != 4 || graph.Vectors[0].Vector[0] != 2 || current.InputSHA256 == next.InputSHA256 {
			t.Fatal("did not use the final stored vector bytes", graph.Vectors)
		}
		return nil, sentinel
	}
	for _, which := range []string{"physical", "policy"} {
		altered := consumer
		if which == "physical" {
			altered.Physical = "different-archive"
		} else {
			altered.Digest = "different policy"
		}
		_, err := s.PublishCurrentEnrolledClusters(ctx, next, split, true, func(*Store) (ClusterConsumerPolicy, error) { return altered, nil }, false, refresh)
		if err == nil || refreshCalls != 0 {
			t.Fatal("identity change used graph refresh", which, err)
		}
	}
	_, e = s.DB().Exec("update thread_vectors set vector_json='[2,1]' where thread_id=? and model=?", ids[0], policy.Model)
	require(e)
	if _, err := s.PublishCurrentEnrolledClusters(ctx, next, split, true, load, false, refresh); !errors.Is(err, sentinel) || refreshCalls != 1 {
		t.Fatal("source drift did not revalidate inside publication", err, refreshCalls)
	}
	require(s.SetAnalyticsState(ctx, "org_watch_dispatch_fence_v1", `{"archive_identity":"fixture"}`))
	if _, live, err := s.clusterWriterWindow(ctx, next, false); !live || !errors.Is(err, ErrClusterWriterWindow) {
		t.Fatal("expired live grant allowed writer", live, err)
	}
	grant(time.Now().UTC())
	if _, live, err := s.clusterWriterWindow(ctx, next, false); !live || err != nil {
		t.Fatal("fresh live writer was not admitted", live, err)
	}
	grant(time.Now().UTC().Add(-165 * time.Second))
	if _, live, err := s.clusterWriterWindow(ctx, next, false); !live || !errors.Is(err, ErrClusterWriterWindow) {
		t.Fatal("insufficient renewal room allowed writer", live, err)
	}
	if _, e = s.DB().Exec("delete from analytics_collection_state where name=?", inboxKey("p", rid)); e != nil {
		t.Fatal(e)
	}
	own, prior, e = s.EnrolledClusterOwner(ctx, rid, policy.Model, policy.Basis)
	if e != nil || own || !prior {
		t.Fatal("parked scope lost its protected publisher", own, prior, e)
	}
}
