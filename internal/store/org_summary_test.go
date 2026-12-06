package store

import (
	"context"
	"encoding/json"
	"errors"

	"testing"
	"time"
)

func TestOrgSummaryDurableChangesRevalidateAndReuse(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	s, policy, auth := reviewInboxFixture(t, "title_original")
	p := OrgSummaryProfile{policy, "gpt-5.4"}
	thread := Thread{RepoID: policy.RepoID, GitHubID: "11", Number: 11, Kind: "issue", State: "open", Title: "sample issue", Body: "source", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: `{"node_id":"Parent11"}`, ContentHash: "source", UpdatedAtGitHub: "2026-07-12T00:00:00Z", UpdatedAt: "2026-07-12T00:00:00Z"}
	var err error
	thread.ID, err = s.UpsertThread(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	comment := Comment{GitHubID: "44", ThreadID: thread.ID, CommentType: "issue_comment", AuthorLogin: "member", Body: "stored comment", CreatedAtGitHub: "2026-07-12T00:00:00Z", RawJSON: `{"node_id":"Child44","created_at":"2026-07-12T00:00:00Z"}`}
	comment.ID, err = s.UpsertComment(ctx, comment)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.UpsertThreadRevisionAndFingerprint(ctx, ThreadEvidence{Thread: thread, Comments: []Comment{comment}}, thread.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	job, err := s.OrgSummaryNext(ctx, p, auth)
	if err != nil || job.Number != 11 {
		t.Fatal("seed", job, err)
	}
	selection, err := s.SelectOrgSummary(ctx, p, 11, auth)
	if err != nil || selection.Status != "ready" {
		t.Fatal("source", selection.Status, err)
	}
	if err = s.ClaimOrgSummary(ctx, p, selection, "claim-one", false, auth); err != nil {
		t.Fatal(err)
	}
	if err = s.ClaimOrgSummary(ctx, p, selection, "other", false, auth); !errors.Is(err, ErrOrgSummaryInFlight) {
		t.Fatal("concurrent duplicate admission", err)
	}
	if _, err = s.DB().Exec("insert into thread_exclusions values('other/test',7,'issue',42,'42','now','owner_requested','fixture'); insert into thread_excluded_nodes values('Child44','other/test',7)"); err != nil {
		t.Fatal(err)
	}
	if yes, err := s.SettleOrgSummary(ctx, p, selection.Task, selection.EnrollmentEpoch, "claim-one", "private fixture summary", false, auth); yes || !errors.Is(err, ErrInboxStale) {
		t.Fatal("withdrawal ignored", yes, err)
	}
	if _, err = s.DB().Exec("delete from thread_excluded_nodes where node_id='Child44'"); err != nil {
		t.Fatal(err)
	}
	yes, err := s.SettleOrgSummary(ctx, p, selection.Task, selection.EnrollmentEpoch, "claim-one", "fixture summary", false, auth)
	if err != nil || !yes {
		t.Fatal("settle", yes, err)
	}
	sel, err := s.SelectOrgSummary(ctx, p, 11, auth)
	if err != nil || sel.Status != "reused" {
		t.Fatal("unchanged", sel.Status, err)
	}
	if err = s.CompleteOrgSummaryJob(ctx, p, job, sel.Status, auth); err != nil {
		t.Fatal(err)
	}
	// The genuine source change, including a new native revision, wakes the same
	// number without a fresh repository scan or repeated generation of old inputs.
	thread.Title = "changed"
	thread.UpdatedAtGitHub = "2026-07-13T00:00:00Z"
	thread.UpdatedAt = thread.UpdatedAtGitHub
	if _, err = s.UpsertThread(ctx, thread); err != nil {
		t.Fatal(err)
	}
	if _, err = s.UpsertThreadRevisionAndFingerprint(ctx, ThreadEvidence{Thread: thread, Comments: []Comment{comment}}, thread.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	again, e := s.OrgSummaryNext(ctx, p, auth)
	if e != nil || again.Number != 11 || again.Version == job.Version {
		t.Fatal("source event", again, e)
	}
	current, e := s.SelectOrgSummary(ctx, p, 11, auth)
	if e != nil || current.Status != "ready" || current.Task.InputHash == sel.Task.InputHash {
		t.Fatal("changed edition", current.Status, e)
	}
	if err = s.ClaimOrgSummary(ctx, p, current, "too-long", false, auth); err != nil {
		t.Fatal(err)
	}
	if err = s.RecordOrgSummaryLimit(ctx, p, current, "other"); !errors.Is(err, ErrInboxStale) {
		t.Fatal("wrong limit claim", err)
	}
	if err = s.RecordOrgSummaryLimit(ctx, p, current, "too-long"); err != nil {
		t.Fatal(err)
	}
	limited, err := s.SelectOrgSummary(ctx, p, 11, auth)
	if err != nil || limited.Status != "provider_input_limit" || summaryLimitIdentity(p, limited) == summaryLimitIdentity(p, sel) {
		t.Fatal("rejected input was not bound to its revision", limited.Status, err)
	}
	if _, err = s.SettleOrgSummary(ctx, p, selection.Task, selection.EnrollmentEpoch, "claim-one", "late fixture", false, auth); !errors.Is(err, ErrInboxStale) {
		t.Fatal("stale response accepted", err)
	}

}

func TestOrgSummaryRequiresPublishedCommentAndExactNumericIDs(t *testing.T) {
	good := Comment{CommentType: "issue_comment", RawJSON: `{"created_at":"2026-07-12T00:00:00Z","_graphql":{"isMinimized":false}}`}
	good.Publication = CommentPublication(good.CommentType, good.RawJSON)
	if !orgSummaryPublicComment(good) {
		t.Fatal("proved public issue comment withheld")
	}
	for _, c := range []struct{ kind, raw string }{
		{"issue_comment", `{"created_at":"2026-07-12T00:00:00Z","_graphql":{"publishedAt":"2026-07-12T00:00:00Z","isMinimized":true,"minimizedReason":"SPAM"}}`},
		{"pull_review", `{"state":"COMMENTED","submitted_at":"2026-07-12T00:00:00Z","_graphql":{"isMinimized":true,"minimizedReason":"OUTDATED"}}`},
	} {
		if !orgSummaryPublicComment(Comment{CommentType: c.kind, RawJSON: c.raw, Publication: CommentPublication(c.kind, c.raw)}) {
			t.Fatal("published native contribution withheld solely on presentation metadata", c.kind)
		}
	}
	for _, tc := range []struct{ kind, raw string }{{"issue_comment", `{"created_at":"2026-07-12T00:00:00Z","_graphql":{"publishedAt":null,"isMinimized":true}}`}, {"pull_review_comment", `{"_graphql":{"publishedAt":"2026-07-12T00:00:00Z","isDraft":true,"isMinimized":false}}`}, {"pull_review", `{"state":"pending","submitted_at":"2026-07-12T00:00:00Z"}`}, {"unsupported", good.RawJSON}} {
		c := Comment{CommentType: tc.kind, RawJSON: tc.raw, Publication: CommentPublication(tc.kind, tc.raw)}
		if orgSummaryPublicComment(c) {
			t.Fatal("unproven comment kind or state sent", tc.kind)
		}
	}
	if canonicalJSON(`{"databaseId":9007199254740993}`) != `{"databaseId":9007199254740993}` || orgSummaryProjection([]byte("9007199254740992"), []byte("9007199254740993")) {
		t.Fatal("lossy provider identity")
	}
}

func TestOrgSummaryChildOnlyWakeAndJournalBoundary(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	s := openTestStore(t, ctx)
	defer s.Close()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); e != nil {
		t.Fatal(e)
	}
	var epoch string
	var generation int64
	if e := s.DB().QueryRow("select epoch,generation from change_contract_state").Scan(&epoch, &generation); e != nil {
		t.Fatal(e)
	}
	if e := s.AdvanceOrgSummaryDependencies(ctx, epoch, generation, map[int64]bool{}); e == nil {
		t.Fatal("v3 dependency stream admitted")
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	if e := s.DB().QueryRow("select epoch,generation from change_contract_state").Scan(&epoch, &generation); e != nil {
		t.Fatal(e)
	}
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	policy := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "fixture", Dimensions: 2}
	p := OrgSummaryProfile{policy, "gpt-5.4"}
	auth := func(context.Context, *Store, InboxPolicy) error { return nil }
	if e := s.EnrollEmbeddingInbox(ctx, policy, auth); e != nil {
		t.Fatal(e)
	}
	th := Thread{RepoID: rid, Number: 12, GitHubID: "12", Title: "fixture PR", State: "open", Kind: "pull_request", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: `{"node_id":"PR12"}`, UpdatedAtGitHub: "2026-07-12T00:00:00Z", UpdatedAt: "2026-07-12T00:00:00Z"}
	var e error
	th.ID, e = s.UpsertThread(ctx, th)
	if e != nil {
		t.Fatal(e)
	}
	graph := `{"id":"RC12","__typename":"PullRequestReviewComment","body":"public inline","publishedAt":"2026-07-12T00:00:00Z","isMinimized":true,"minimizedReason":"OUTDATED"}`
	comment := Comment{ThreadID: th.ID, CommentType: "pull_review_comment", GitHubID: "44", Body: "public inline", AuthorLogin: "fixture", CreatedAtGitHub: th.UpdatedAt, UpdatedAtGitHub: th.UpdatedAt, RawJSON: `{"node_id":"RC12","_graphql":` + graph + "}"}
	comment.ID, e = s.UpsertComment(ctx, comment)
	if e != nil {
		t.Fatal(e)
	}
	review := PullRequestReviewThread{ReviewThreadID: "RT12", Path: "test.go", FirstCommentBody: comment.Body, FirstAuthorLogin: comment.AuthorLogin, CommentsJSON: "[" + graph + "]", RawJSON: "{}"}
	if _, e = s.UpsertThreadRevisionAndFingerprint(ctx, ThreadEvidence{Thread: th, Comments: []Comment{comment}, ReviewThreads: []PullRequestReviewThread{review}}, th.UpdatedAt); e != nil {
		t.Fatal(e)
	}
	allowed := map[int64]bool{rid: true}
	job, e := s.OrgSummaryNext(ctx, p, auth)
	if e != nil || job.Number != 12 {
		t.Fatal(job, e)
	}
	x, e := s.SelectOrgSummary(ctx, p, 12, auth)
	if e != nil || x.Status != "waiting" {
		t.Fatal("stale child accepted", x.Status, e)
	}
	if e = s.CompleteOrgSummaryJob(ctx, p, job, "waiting", auth); e != nil {
		t.Fatal(e)
	}
	if e = s.AdvanceOrgSummaryDependencies(ctx, epoch, generation, allowed); e != nil {
		t.Fatal(e)
	}
	// Re-load the predecessor cursor and waiting set with no intervening
	// source change. The policy migration must reselect just this wait.
	cursorKey := summaryGenerationDependencies.cursor
	raw, e := s.AnalyticsState(ctx, cursorKey)
	if e != nil {
		t.Fatal(e)
	}
	var legacy map[string]any
	if e = json.Unmarshal([]byte(raw), &legacy); e != nil {
		t.Fatal(e)
	}
	delete(legacy, "PublishedModerationSupported")
	stable, _ := json.Marshal(legacy)
	if e = s.SetAnalyticsState(ctx, cursorKey, string(stable)); e != nil {
		t.Fatal(e)
	}
	if e = s.AdvanceOrgSummaryDependencies(ctx, epoch, generation, allowed); e != nil {
		t.Fatal(e)
	}
	job, e = s.OrgSummaryNext(ctx, p, auth)
	if e != nil || job.Number != 12 {
		t.Fatal("publication upgrade lost existing wait", job, e)
	}
	if e = s.CompleteOrgSummaryJob(ctx, p, job, "waiting", auth); e != nil {
		t.Fatal(e)
	}
	if e = s.UpsertPullRequestReviewThreads(ctx, th.ID, th.UpdatedAt, []PullRequestReviewThread{review}); e != nil {
		t.Fatal(e)
	}
	if e = s.AdvanceOrgSummaryDependencies(ctx, epoch, generation, map[int64]bool{}); e != nil {
		t.Fatal(e)
	}
	job, e = s.OrgSummaryNext(ctx, p, auth)
	if e != nil || job.Number != 0 {
		t.Fatal("outside scope job", job, e)
	}
	if e = s.AdvanceOrgSummaryDependencies(ctx, epoch, generation, allowed); e != nil {
		t.Fatal(e)
	}
	job, e = s.OrgSummaryNext(ctx, p, auth)
	if e != nil || job.Number != 12 {
		t.Fatal("re-admission lost child repair", job, e)
	}
	x, e = s.SelectOrgSummary(ctx, p, 12, auth)
	if e != nil || x.Status != "ready" {
		t.Fatal("repaired unchanged revision not dispatchable", x.Status, e)
	}
}
