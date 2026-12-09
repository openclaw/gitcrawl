package store

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"strings"
	"testing"
	"time"
)

func TestMeaningfulHistoryCollectsAcceptedEditsAndRetiresReplay(t *testing.T) {
	ctx := t.Context()
	st, repo := recordFixture(t)
	clock := func(i int) string { return fmt.Sprintf("2026-11-01T00:%02d:00Z", i) }
	thread := prThread(repo, prRaw("CLEAN", clock(1), "first"), "first", clock(1), clock(1))
	thread.Body = "baseline body"
	thread.LabelsJSON = `[{"name":"docs"}]`
	applied := func(n int, state string, incomplete bool) int64 {
		t.Helper()
		thread.UpdatedAtGitHub = clock(n)
		thread.UpdatedAt = clock(n)
		thread.LastPulledAt = clock(n)
		thread.RawJSON = prRaw(state, clock(n), thread.Title)
		// A test-merge SHA can vary independently of authored state.
		var raw map[string]any
		if e := json.Unmarshal([]byte(thread.RawJSON), &raw); e != nil {
			t.Fatal(e)
		}
		raw["merge_commit_sha"] = fmt.Sprintf("%040x", n)
		raw["merged_by"] = map[string]string{"login": "merger"}
		bytes, _ := json.Marshal(raw)
		thread.RawJSON = string(bytes)
		v, e := st.UpsertThreadObservation(ctx, thread, UpsertThreadOptions{IncompleteEvidence: incomplete})
		if e != nil {
			t.Fatal(e)
		}
		return v.ID
	}
	id := applied(1, "CLEAN", true)
	scalar := func(query string, args ...any) int64 {
		t.Helper()
		var n int64
		if e := st.DB().QueryRow(query, args...).Scan(&n); e != nil {
			t.Fatal(e)
		}
		return n
	}
	oldChecks := scalar("select count(*) from record_check_observations")
	oldMerges := scalar("select count(*) from pull_request_merge_state_events")
	oldTop := scalar("select max(id) from pull_request_merge_state_events")
	oldCookie := scalar("pragma schema_version")
	if e := st.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	if e := st.EnableMeaningfulHistory(ctx); e != nil || scalar("pragma schema_version") != oldCookie+1 {
		t.Fatal("non-idempotent cutover", e)
	}
	cutoff := st.meaningfulMergeFloor
	if cutoff == nil || *cutoff != oldTop {
		t.Fatal("wrong cutoff", cutoff, oldTop)
	}
	// Reopening a normal writer, including a writer that skips migration, must
	// detect the source mode without changing the source cookie/proof.
	reopened, e := OpenWritableWithoutMigration(ctx, st.Path())
	if e != nil {
		t.Fatal(e)
	}
	if reopened.meaningfulMergeFloor == nil || *reopened.meaningfulMergeFloor != oldTop {
		t.Fatal("reopen lost history mode")
	}
	reopened.Close()
	applied(2, "BLOCKED", true)
	thread.Title = "changed"
	thread.Body = "new body"
	applied(3, "CLEAN", true)
	applied(4, "UNKNOWN", true)
	thread.State = "closed"
	thread.MergedAtGitHub = clock(5)
	thread.ClosedAtGitHub = clock(5)
	applied(5, "BLOCKED", true)
	applied(5, "BLOCKED", false) // completing child evidence alone is not another edit
	thread.Title = "stale"
	thread.Body = "discard"
	applied(1, "BEHIND", true)
	thread.Title = "first"
	thread.Body = "baseline body"
	applied(6, "CLEAN", true)
	if e = st.RetainHydrationObservation(ctx, id, clock(6), 25, map[string]any{"provider": "discarded"}); e != nil {
		t.Fatal(e)
	}
	if e = st.SaveAnalyticsCoverage(ctx, "openclaw/gitcrawl", clock(6), 9, 11); e != nil {
		t.Fatal(e)
	}
	if n := scalar("select count(*) from analytics_coverage_count_samples where issues=9 and pull_requests=11"); n != 1 {
		t.Fatal("lost provider totals", n)
	}
	if n := scalar("select count(*) from record_check_observations where source_table<>?", contentRevisionFamily); n != oldChecks {
		t.Fatal("forensic checks changed", n, oldChecks)
	}
	if n := scalar("select count(*) from pull_request_merge_state_events"); n != oldMerges+1 {
		t.Fatal("mergeability kept multiple post-cutover rows", n, oldMerges)
	}
	if v := scalar("select count(*) from pull_request_merge_state_events where id=? and merge_state_status='CLEAN'", oldTop); v != 1 {
		t.Fatal("old mergeability row overwritten")
	}
	rows, e := st.DB().Query("select observed_at,check_json,evidence_sha256 from record_check_observations where source_table=? order by id", contentRevisionFamily)
	if e != nil {
		t.Fatal(e)
	}
	type saved struct {
		at     string
		v      threadContentRevision
		digest string
	}
	var items []saved
	for rows.Next() {
		var x saved
		var wire string
		if e = rows.Scan(&x.at, &wire, &x.digest); e != nil {
			t.Fatal(e)
		}
		if e = json.Unmarshal([]byte(wire), &x.v); e != nil {
			t.Fatal(e)
		}
		items = append(items, x)
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	if len(items) != 4 {
		t.Fatalf("expected baseline, edit, merge and returned text, got %d: %+v", len(items), items)
	}
	for i, want := range []string{"baseline body", "new body", "new body", "baseline body"} {
		x := items[i]
		body, e := st.EvidenceRaw(ctx, x.digest)
		if e != nil || string(body) != want || x.v.Schema != "gitcrawl.thread-content-revision.v1" || x.v.ThreadID != fmt.Sprint(id) || x.v.Number != thread.Number || x.digest != x.v.BodySHA {
			t.Fatalf("bad occurrence %d: %+v %s %v", i, x, body, e)
		}
	}
	if items[2].v.Merged != clock(5) || items[2].v.Closed != clock(5) || items[2].v.State != "closed" || items[1].v.Merged != "" || items[1].v.MergeCommit != "" || items[2].v.MergeCommit != fmt.Sprintf("%040x", 5) || items[2].v.MergedBy != "merger" || items[0].v.Title != "first" || items[1].v.Title != "changed" {
		t.Fatal("actual merge/edit metadata lost", items)
	}
	if items[0].digest != items[3].digest || items[1].digest != items[2].digest {
		t.Fatal("duplicated body values")
	}
}

func TestMeaningfulHistoryProtectedCookie(t *testing.T) {
	ctx := t.Context()
	st, publication, _ := codeTestSetup(t)
	if _, e := st.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := st.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	rid, _ := inboxTestGrant(t, func() *Store { return st })
	p := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "text-embedding-3-large", Dimensions: 3072}
	if e := st.EnrollEmbeddingInbox(ctx, p, func(context.Context, *Store, InboxPolicy) error { return nil }); e != nil {
		t.Fatal(e)
	}
	if e := st.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	if e := st.EnableOrgInputProof(ctx); e != nil {
		t.Fatal(e)
	}
	var epoch string
	var gen int64
	if e := st.DB().QueryRow("select epoch,generation from change_contract_state").Scan(&epoch, &gen); e != nil {
		t.Fatal(e)
	}
	files := []orgcode.Member{codeTestMember("proof.go", "published bytes")}
	publication = codeTestSeal(publication, files...)
	if _, e := st.StageOrgCodePage(ctx, publication, pageTestSource(files)); e != nil {
		t.Fatal(e)
	}
	seal, e := st.PromoteOrgCodePage(ctx, publication)
	if e != nil {
		t.Fatal(e)
	}
	pending := codeTestNext(publication)
	nextFiles := []orgcode.Member{codeTestMember("next.go", "staged bytes")}
	pending = codeTestSeal(pending, nextFiles...)
	if _, e = st.StageOrgCodePage(ctx, pending, pageTestSource(nextFiles)); e != nil {
		t.Fatal(e)
	}
	before, e := st.inboxLoad(ctx, rid)
	if e != nil {
		t.Fatal(e)
	}
	prior, e := st.AnalyticsState(ctx, nativeInputCookieKey)
	if e != nil {
		t.Fatal(e)
	}
	if e = st.SetAnalyticsState(ctx, nativeInputCookieKey, "broken"); e != nil {
		t.Fatal(e)
	}
	if e = st.EnableMeaningfulHistory(ctx); e == nil {
		t.Fatal("accepted unverified input cookie")
	}
	if val, _ := st.AnalyticsState(ctx, meaningfulHistoryKey); val != "" {
		t.Fatal("partial activation")
	}
	if e = st.SetAnalyticsState(ctx, nativeInputCookieKey, prior); e != nil {
		t.Fatal(e)
	}
	if e = st.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	after, e := st.inboxLoad(ctx, rid)
	if e != nil || after.Cookie != before.Cookie+1 {
		t.Fatal("lost input continuity", before, after, e)
	}
	before.Cookie = after.Cookie
	b, _ := json.Marshal(before)
	a, _ := json.Marshal(after)
	if string(b) != string(a) {
		t.Fatal("embedding policy changed")
	}
	if e = st.DB().QueryRow("select epoch,generation from change_contract_state where epoch=? and generation=?", epoch, gen).Scan(&epoch, &gen); e != nil {
		t.Fatal(e)
	}
	if e = st.EnableOrgInputProof(ctx); e != nil {
		t.Fatal("ordinary attestation failed", e)
	}
	var ddl string
	if e = st.DB().QueryRow("select sql from sqlite_schema where name=?", meaningfulHistoryGuard).Scan(&ddl); e != nil || strings.TrimSpace(ddl) != meaningfulHistoryGuardSQL {
		t.Fatal("new guard absent", ddl, e)
	}
	if ok, e := VerifyOrgCodePageSeal(ctx, st.q(), seal); e != nil || !ok {
		t.Fatal("published file seal lost", ok, e)
	}
	if _, e = st.PromoteOrgCodePage(ctx, pending); e != nil {
		t.Fatal("staged file cursor lost", e)
	}
	ro, e := OpenReadOnly(ctx, st.Path())
	if e != nil {
		t.Fatal(e)
	}
	defer ro.Close()
	status, e := ro.RecordEfficiencyStatus(ctx)
	if e != nil || !status.MeaningfulHistory {
		t.Fatal("read-only owner status", e)
	}
}

func TestMeaningfulHistoryRetainsSparseSourceFieldsAndLocalEdits(t *testing.T) {
	ctx := t.Context()
	s, repo := recordFixture(t)
	other, e := OpenWritableWithoutMigration(ctx, s.Path())
	if e != nil {
		t.Fatal(e)
	}
	defer other.Close()
	if e = s.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	clock := func(i int) string { return fmt.Sprintf("2026-11-02T00:%02d:00Z", i) }
	th := prThread(repo, "{}", "issue", clock(1), clock(1))
	th.Kind = "issue"
	th.State = "closed"
	apply := func(seq int, fields map[string]any) {
		t.Helper()
		fields["node_id"] = "I_opaque"
		th.GitHubID = "I_opaque"
		th.UpdatedAt = clock(seq)
		th.LastPulledAt = th.UpdatedAt
		th.UpdatedAtGitHub = th.UpdatedAt
		data, _ := json.Marshal(fields)
		th.RawJSON = string(data)
		res, e := other.UpsertThreadObservation(ctx, th, UpsertThreadOptions{IncompleteEvidence: true})
		if e != nil {
			t.Fatal(e)
		}
		th.ID = res.ID
	}
	milestone := func(n int) map[string]any {
		return map[string]any{"number": n, "title": "release", "state": "OPEN", "url": "https://github.com/openclaw/gitcrawl/milestone/1"}
	}
	apply(1, map[string]any{"_graphql": map[string]any{"id": "I_opaque", "stateReason": "COMPLETED", "locked": true, "activeLockReason": "OFF_TOPIC", "milestone": milestone(1)}})
	apply(2, map[string]any{}) // a sparse representation did not clear any provider relationship
	apply(3, map[string]any{"state_reason": "not_planned", "locked": false, "active_lock_reason": nil, "milestone": milestone(2)})
	apply(4, map[string]any{"milestone": nil})
	if e = other.CloseThreadLocally(ctx, repo, th.Number, "operator"); e != nil {
		t.Fatal(e)
	}
	if e = other.ReopenThreadLocally(ctx, repo, th.Number); e != nil {
		t.Fatal(e)
	}
	rows, e := s.DB().Query("select check_json from record_check_observations where source_table=? order by id", contentRevisionFamily)
	if e != nil {
		t.Fatal(e)
	}
	var revisions []threadContentRevision
	for rows.Next() {
		var b []byte
		var v threadContentRevision
		if e = rows.Scan(&b); e != nil {
			t.Fatal(e)
		}
		if e = json.Unmarshal(b, &v); e != nil {
			t.Fatal(e)
		}
		revisions = append(revisions, v)
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	if len(revisions) != 5 {
		t.Fatalf("unexpected revision count %d", len(revisions))
	}
	if v := revisions[0]; v.GitHubID != "I_opaque" || v.StateReason != "completed" || v.Locked == nil || !*v.Locked || v.LockReason != "off_topic" || v.Milestone == nil || v.Milestone.Number != 1 {
		t.Fatal("missing first source fields", v)
	}
	if v := revisions[1]; v.StateReason != "not_planned" || v.Locked == nil || *v.Locked || v.LockReason != "" || v.Milestone == nil || v.Milestone.Number != 2 {
		t.Fatal("missing updated source fields", v)
	}
	if revisions[2].Milestone != nil || revisions[3].ClosedLocal == "" || revisions[3].CloseReason != "operator" || revisions[4].ClosedLocal != "" {
		t.Fatal("explicit clear and local closure lost")
	}
}
func TestMeaningfulHistoryRepositoryCountersAndActualPRDetail(t *testing.T) {
	ctx := t.Context()
	s, rid := recordFixture(t)
	if e := s.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	at := func(i int) string { return fmt.Sprintf("2026-11-02T02:%02d:00Z", i) }
	for i, v := range []int{10, 11, 10, 10} {
		r := Repository{Owner: "openclaw", Name: "gitcrawl", FullName: "openclaw/gitcrawl", GitHubRepoID: "1", UpdatedAt: at(i), RawJSON: fmt.Sprintf(`{"id":1,"node_id":"R_metric","full_name":"openclaw/gitcrawl","private":false,"stargazers_count":%d,"subscribers_count":0,"open_issues_count":null}`, v)}
		if _, e := s.UpsertRepository(ctx, r); e != nil {
			t.Fatal(e)
		}
	}
	var values string
	if e := s.DB().QueryRow(`select group_concat(stars,',') from (select json_extract(check_json,'$.counters.stargazers_count') stars from record_check_observations where source_table='repository_metric_observation' and evidence_sha256 is null and json_extract(check_json,'$.counters.subscribers_count')=0 and json_type(check_json,'$.counters.open_issues_count') is null order by id)`).Scan(&values); e != nil || values != "10,11,10,10" {
		t.Fatal(values, e)
	}
	th := prThread(rid, `{"node_id":"PR_M"}`, "PR", at(1), at(2))
	th.State = "closed"
	th.ClosedAtGitHub = at(1)
	th.MergedAtGitHub = at(1)
	id, e := s.UpsertThread(ctx, th, UpsertThreadOptions{IncompleteEvidence: true})
	if e != nil {
		t.Fatal(e)
	}
	const sha = "1111111111111111111111111111111111111111"
	detail := PullRequestDetail{ThreadID: id, RepoID: rid, Number: th.Number, RawJSON: fmt.Sprintf(`{"_gitcrawl_source":"graphql","_graphql":{"id":"PR_M","mergedAt":%q,"mergeCommit":{"oid":%q},"mergedBy":{"login":"Alice"}},"merged_at":%q,"merged_by":{"login":"Alice"},"merge_commit_sha":%q}`, at(1), sha, at(1), sha), FetchedAt: at(3), UpdatedAt: at(3)}
	if e = s.UpsertPullRequestCache(ctx, detail, nil, nil, nil, nil); e != nil {
		t.Fatal(e)
	}
	th.LastPulledAt = at(4)
	th.UpdatedAt = at(4)
	th.UpdatedAtGitHub = at(4)
	if _, e = s.UpsertThread(ctx, th); e != nil {
		t.Fatal(e)
	}
	var body string
	var count int
	if e = s.DB().QueryRow("select count(*),max(json_extract(check_json,'$.merged_by')) from record_check_observations where source_table=? and source_key=?", contentRevisionFamily, fmt.Sprint(id)).Scan(&count, &body); e != nil || count != 2 || body != "Alice" {
		t.Fatal(count, body, e)
	}
	if e = s.DB().QueryRow("select raw_json from pull_request_details where thread_id=?", id).Scan(&body); e != nil || strings.Contains(body, "_graphql_ref") || !strings.Contains(body, sha) {
		t.Fatal("invalid compact PR detail", e)
	}
}
func TestMeaningfulHistoryFullRevisionIgnoresChangingMergeability(t *testing.T) {
	ctx := t.Context()
	s, repo := recordFixture(t)
	at := "2026-11-02T05:00:00Z"
	th := prThread(repo, prRaw("CLEAN", at, "v"), "v", at, at)
	var e error
	th.ID, e = s.UpsertThread(ctx, th)
	if e != nil {
		t.Fatal(e)
	}
	detail := &PullRequestDetail{ThreadID: th.ID, RepoID: repo, Number: th.Number, MergeableState: "clean"}
	evidence := ThreadEvidence{Thread: th, Detail: detail}
	initial, e := s.UpsertThreadRevisionAndFingerprint(ctx, evidence, at)
	if e != nil || !initial.RevisionCreated {
		t.Fatal(initial, e)
	}
	if e = s.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	detail.MergeableState = "blocked"
	repeat, e := s.UpsertThreadRevisionAndFingerprint(ctx, evidence, at)
	if e != nil || repeat.RevisionCreated || repeat.RevisionID != initial.RevisionID {
		t.Fatal("mergeability-only hydration rotated revision", initial, repeat, e)
	}
}

func TestMeaningfulHistoryBodyBytes(t *testing.T) {
	s, r := recordFixture(t)
	ctx := t.Context()
	if e := s.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	for i, v := range []string{"", "\ufeffNUL\x00end"} {
		at := fmt.Sprintf("2026-11-02T09:%02d:00Z", i)
		th := prThread(r, prRaw("CLEAN", at, "body"), "body", at, at)
		th.Body = v
		id, e := s.UpsertThread(ctx, th, UpsertThreadOptions{IncompleteEvidence: true})
		if e != nil {
			t.Fatal(e)
		}
		var hash, typ string
		if e = s.DB().QueryRow(`select o.evidence_sha256,typeof(b.raw_bytes) from record_check_observations o join record_evidence_blobs b on b.sha256=o.evidence_sha256 where o.source_table=? and o.source_key=? order by o.id desc limit 1`, contentRevisionFamily, fmt.Sprint(id)).Scan(&hash, &typ); e != nil {
			t.Fatal(e)
		}
		got, e := s.EvidenceRaw(ctx, hash)
		if e != nil || typ != "blob" || string(got) != v {
			t.Fatalf("wrong body bytes: type=%s err=%v actual=%x want=%x", typ, e, got, v)
		}
	}
}

func TestMeaningfulHistoryFirstSparseOverwriteKeepsBaseline(t *testing.T) {
	s, r := recordFixture(t)
	ctx := t.Context()
	th := prThread(r, `{"node_id":"I_previous","_graphql":{"milestone":{"number":3,"title":"prior milestone"},"stateReason":"COMPLETED"}}`, "pre", "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z")
	th.Kind = "issue"
	th.GitHubID = "I_previous"
	th.State = "closed"
	if _, e := s.UpsertThread(ctx, th, UpsertThreadOptions{IncompleteEvidence: true}); e != nil {
		t.Fatal(e)
	}
	if e := s.EnableMeaningfulHistory(ctx); e != nil {
		t.Fatal(e)
	}
	for i, v := range []string{`{"node_id":"I_previous"}`, `{"node_id":"I_previous"}`, `{"node_id":"I_previous","milestone":null}`} {
		th.RawJSON = v
		th.UpdatedAt = fmt.Sprintf("2026-12-01T00:%02d:00Z", i+1)
		th.LastPulledAt = th.UpdatedAt
		th.UpdatedAtGitHub = th.UpdatedAt
		if _, e := s.UpsertThread(ctx, th, UpsertThreadOptions{IncompleteEvidence: true}); e != nil {
			t.Fatal(e)
		}
	}
	var n int
	var milestones, reasons string
	if e := s.DB().QueryRow(`select count(*),group_concat(coalesce(json_extract(check_json,'$.milestone.number'),'removed'),','),group_concat(json_extract(check_json,'$.state_reason'),',') from (select check_json from record_check_observations where source_table=? order by id)`, contentRevisionFamily).Scan(&n, &milestones, &reasons); e != nil || n != 2 || milestones != "3,removed" || reasons != "completed,completed" {
		t.Fatal(n, milestones, reasons, e)
	}
}
