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
