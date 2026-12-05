package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestV4GeneratedSummaryEmbeddingRequiresMatchingRunAndContributors(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, ctx)
	defer s.Close()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	policy := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "llm_key_summary", Model: "text-embedding-3-large", Dimensions: 3072}
	auth := func(context.Context, *Store, InboxPolicy) error { return nil }
	if e := s.EnrollEmbeddingInbox(ctx, policy, auth); e != nil {
		t.Fatal(e)
	}
	pr := OrgSummaryProfile{policy, "gpt-5.4"}
	th := Thread{RepoID: rid, GitHubID: "11", Number: 11, Kind: "issue", State: "open", Title: "test", Body: "source", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: `{"node_id":"Parent11"}`, ContentHash: "source", UpdatedAtGitHub: "2026-07-12T00:00:00Z", UpdatedAt: "2026-07-12T00:00:00Z"}
	var e error
	th.ID, e = s.UpsertThread(ctx, th)
	if e != nil {
		t.Fatal(e)
	}
	ch := Comment{GitHubID: "44", ThreadID: th.ID, CommentType: "issue_comment", AuthorLogin: "member", Body: "stored", CreatedAtGitHub: th.UpdatedAt, RawJSON: `{"node_id":"Child44","created_at":"2026-07-12T00:00:00Z"}`}
	ch.ID, e = s.UpsertComment(ctx, ch)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.UpsertThreadRevisionAndFingerprint(ctx, ThreadEvidence{Thread: th, Comments: []Comment{ch}}, th.UpdatedAt); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec("insert into thread_exclusions values('other/test',7,'issue',42,'42','now','owner_requested','fixture'); insert into thread_excluded_nodes values('different','other/test',7)"); e != nil {
		t.Fatal(e)
	}
	cur, e := s.SelectOrgSummary(ctx, pr, 11, auth)
	if e != nil || cur.Status != "ready" {
		t.Fatal(cur.Status, e)
	}
	if e = s.ClaimOrgSummary(ctx, pr, cur, "claim", false, auth); e != nil {
		t.Fatal(e)
	}
	text := strings.Repeat("safe long summary. ", 5000)
	if ok, e := s.SettleOrgSummary(ctx, pr, cur.Task, cur.EnrollmentEpoch, "claim", text, false, auth); e != nil || !ok {
		t.Fatal("settle", ok, e)
	}
	en, e := s.inboxLoad(ctx, rid)
	if e != nil {
		t.Fatal(e)
	}
	j := InboxJob{RepoID: rid, ThreadID: th.ID, Number: 11, Kind: "issue", ProviderThreadID: "11", Version: "version"}
	expected, _, _ := embeddingTextForBasisWithMeta(policy.Basis, th.Title, "", "", "", text)
	verify := func(want string) {
		t.Helper()
		e := s.WithTx(ctx, func(tx *Store) error {
			job, state, e := tx.inboxCurrent(ctx, en, j)
			if e != nil {
				return e
			}
			if state != want || want == "ready" && (job.Text != expected || job.ContentHash != embeddingContentHash(policy.Basis, policy.Model, expected)) {
				return fmt.Errorf("state=%s expected=%s bytes=%d", state, want, len(job.Text))
			}
			return nil
		})
		if e != nil {
			t.Fatal(e)
		}
	}
	verify("ready")
	if _, e = s.DB().Exec("delete from analytics_collection_state where name=?", summaryProducerRunKey(rid, cur.Task.RevisionID, pr.Model, cur.Task.InputHash, StableHash(strings.TrimSpace(text)))); e != nil {
		t.Fatal(e)
	}
	verify("ready") // existing native run discovered through bounded, durable migration.
	// A pre-upgrade global proof sweep can already be complete. Embedding-only
	// selection seeds its own waiting refs and tracks later blob repair events.
	if _, e = s.DB().Exec("delete from analytics_collection_state where name glob 'native_embed_inbox_v1:q:*'"); e != nil {
		t.Fatal(e)
	}
	if e = s.SetAnalyticsState(ctx, fmt.Sprintf("native_embed_prefix_wait_cursor_v1:%d", rid), "done/"+en.Epoch); e != nil {
		t.Fatal(e)
	}
	payload, _ := json.Marshal(j)
	if e = s.SetAnalyticsState(ctx, fmt.Sprintf("%sw:%d:%d", inboxPrefix, rid, th.ID), string(payload)); e != nil {
		t.Fatal(e)
	}
	pending, e := s.SummaryEmbeddingNeedsQueueCheck(ctx, rid)
	if e != nil || !pending {
		t.Fatal("old waiting row did not become schedulable", pending, e)
	}
	ready, e := s.NextEmbeddingInbox(ctx, rid, 8, auth)
	if e != nil || len(ready) != 1 || ready[0].Hash != embeddingContentHash(policy.Basis, policy.Model, expected) {
		t.Fatal("waiting upgrade", len(ready), e)
	}
	var blob int64
	if e = s.DB().QueryRow("select raw_json_blob_id from thread_revisions where id=?", cur.Task.RevisionID).Scan(&blob); e != nil {
		t.Fatal(e)
	}
	var canonical string
	if e = s.DB().QueryRow("select inline_text from blobs where id=?", blob).Scan(&canonical); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec("update blobs set inline_text='{}' where id=?", blob); e != nil {
		t.Fatal(e)
	}
	ready, e = s.NextEmbeddingInbox(ctx, rid, 8, auth)
	if e != nil || len(ready) != 0 {
		t.Fatal("missing source fingerprint", len(ready), e)
	}
	if _, e = s.DB().Exec("update blobs set inline_text=? where id=?", canonical, blob); e != nil {
		t.Fatal(e)
	}
	pending, e = s.SummaryEmbeddingNeedsQueueCheck(ctx, rid)
	if e != nil || !pending {
		t.Fatal("embedding-only repair not schedulable", pending, e)
	}
	ready, e = s.NextEmbeddingInbox(ctx, rid, 8, auth)
	if e != nil || len(ready) != 1 {
		t.Fatal("embedding-only blob repair did not wake", len(ready), e)
	}

	if _, e = s.DB().Exec("insert into thread_excluded_nodes values('Child44','other/test',7)"); e != nil {
		t.Fatal(e)
	}
	verify("waiting")
	if _, e = s.DB().Exec("delete from thread_excluded_nodes where node_id='Child44'"); e != nil {
		t.Fatal(e)
	}
	verify("ready")
	// A forced regeneration of one revision may be more than one migration
	// interval after its previous (independently valid) output.
	for i := 0; i < 135; i++ {
		_, e = s.RecordRun(ctx, RunRecord{RepoID: rid, Kind: "summary", Scope: "legacy", Status: "success", StartedAt: th.UpdatedAt, FinishedAt: th.UpdatedAt, StatsJSON: "{}"})
		if e != nil {
			t.Fatal(e)
		}
	}
	fresh, e := s.SelectOrgSummary(ctx, pr, 11, auth)
	if e != nil || fresh.Status != "reused" {
		t.Fatal(fresh.Status, e)
	}
	if e = s.ClaimOrgSummary(ctx, pr, fresh, "force", true, auth); e != nil {
		t.Fatal(e)
	}
	replacement := strings.Repeat("new reviewed result. ", 4500)
	if ok, e := s.SettleOrgSummary(ctx, pr, fresh.Task, fresh.EnrollmentEpoch, "force", replacement, true, auth); e != nil || !ok {
		t.Fatal("new output", ok, e)
	}
	if _, e = s.DB().Exec("delete from analytics_collection_state where name in (?,?)", summaryProducerRunKey(rid, cur.Task.RevisionID, pr.Model, cur.Task.InputHash, StableHash(strings.TrimSpace(replacement))), fmt.Sprintf("org_native_summary_producer_run_cursor_v1:%d", rid)); e != nil {
		t.Fatal(e)
	}
	expected, _, _ = embeddingTextForBasisWithMeta(policy.Basis, th.Title, "", "", "", replacement)
	verify("preparing")
	verify("preparing")
	verify("ready")
	if _, e = s.DB().Exec("delete from thread_excluded_nodes where node_id='different'"); e != nil {
		t.Fatal(e)
	}
	verify("ready")
	if _, e = s.DB().Exec("update summary_runs set stats_json=json_set(stats_json,'$.output_hash','wrong')"); e != nil {
		t.Fatal(e)
	}
	verify("waiting")
	// Generation remains open-only. A separately approved embedding may select
	// a proven historical closed edition when its policy explicitly includes it.
	th.State = "closed"
	th.UpdatedAt = "2026-07-15T00:00:00Z"
	th.UpdatedAtGitHub = th.UpdatedAt
	if _, e = s.UpsertThread(ctx, th); e != nil {
		t.Fatal(e)
	}
	if _, e = s.UpsertThreadRevisionAndFingerprint(ctx, ThreadEvidence{Thread: th, Comments: []Comment{ch}}, th.UpdatedAt); e != nil {
		t.Fatal(e)
	}
	openOnly, e := s.SelectOrgSummary(ctx, pr, 11, auth)
	if e != nil || openOnly.Status != "withdrawn" {
		t.Fatal("generation admission changed", openOnly.Status, e)
	}
	en.Policy.IncludeClosed = true
	closed, e := s.currentSummaryEvidence(ctx, pr, en.Epoch, 11, true)
	if e != nil || closed.Status != "ready" {
		t.Fatal("closed evidence", closed.Status, e)
	}
	out := "closed source edition"
	hash := StableHash(out)
	if e = s.UpsertThreadKeySummary(ctx, ThreadKeySummary{ThreadRevisionID: closed.Task.RevisionID, SummaryKind: SummaryKindLLMKey, PromptVersion: SummaryPromptVersionV1, Provider: "openai", Model: pr.Model, InputHash: closed.Task.InputHash, OutputHash: hash, KeyText: out, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}); e != nil {
		t.Fatal(e)
	}
	data, _ := json.Marshal(producerSummaryRun{Repository: policy.Repository, Model: pr.Model, Kind: SummaryKindLLMKey, Status: "success", RevisionID: closed.Task.RevisionID, Number: 11, Selected: 1, Summarized: 1, Input: closed.Task.InputHash, Output: hash})
	if _, e = s.RecordRun(ctx, RunRecord{RepoID: rid, Kind: "summary", Scope: "number:11", Status: "success", StartedAt: th.UpdatedAt, FinishedAt: th.UpdatedAt, StatsJSON: string(data)}); e != nil {
		t.Fatal(e)
	}
	expected, _, _ = embeddingTextForBasisWithMeta(policy.Basis, th.Title, "", "", "", out)
	verify("ready")
	en.Policy.IncludeClosed = false
	verify("withdrawn")

}
