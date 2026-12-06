package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// A repository-bound wire transport for the early-created membership census.
// Ordinary updated-event discovery and full child hydration use the original
// Gitcrawl test transport.
type fixedHistoryFixture struct {
	witnessFixture
	issueIDs  []int
	nodes     map[int]string
	fullPages int
	tail      bool
}

func (f *fixedHistoryFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path != "/graphql" {
		return f.witnessFixture.RoundTrip(req)
	}
	b, e := io.ReadAll(req.Body)
	if e != nil {
		return nil, e
	}
	req.Body = io.NopCloser(bytes.NewReader(b))
	var request struct {
		Query     string
		Variables map[string]any
	}
	if e = json.Unmarshal(b, &request); e != nil {
		return nil, e
	}
	if !strings.Contains(request.Query, "field:CREATED_AT") {
		return f.witnessFixture.RoundTrip(req)
	}
	f.fullPages++
	kind := "issues"
	ids := f.issueIDs
	if strings.Contains(request.Query, "pullRequests(first:") {
		kind = "pullRequests"
		ids = []int{8}
	}
	rows := []any{}
	for _, n := range ids {
		node := fmt.Sprintf("I_%d", n)
		if n == 8 {
			node = "PR_8"
		}
		if alt := f.nodes[n]; alt != "" {
			node = alt
		}
		rows = append(rows, map[string]any{"number": n, "id": node, "createdAt": sliceOld})
	}
	if f.tail {
		rows = append(rows, map[string]any{"number": 1000, "id": fmt.Sprintf("later_%s", kind), "createdAt": "2099-01-01T00:00:00Z"})
	}
	conn := sliceConnection(rows)
	if f.tail {
		conn["totalCount"] = 100000
		conn["pageInfo"] = map[string]any{"hasNextPage": true, "endCursor": "unused"}
	}
	repo := sliceRepoGraph()
	repo["__typename"] = "Repository"
	repo["owner"] = map[string]any{"__typename": "Organization", "login": "example", "databaseId": 42}
	repo[kind] = conn
	data := map[string]any{"data": map[string]any{"repository": repo, "rateLimit": map[string]any{"remaining": 19000, "cost": 1, "limit": 20000, "resetAt": "2099-01-01T00:00:00Z"}}}
	raw, _ := json.Marshal(data)
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(raw)), Request: req}, nil
}
func (f *fixedHistoryFixture) client() *gh.Client {
	return gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}})
}

func fixedCheck(t *testing.T, s *store.Store) (orgSliceState, string) {
	t.Helper()
	ctx := t.Context()
	raw, e := s.AnalyticsState(ctx, orgSliceKey(sliceRepo))
	if e != nil {
		t.Fatal(e)
	}
	var p orgSliceState
	if raw != "" {
		if e = json.Unmarshal([]byte(raw), &p); e != nil {
			t.Fatal(e)
		}
		if e = restoreFixedShadow(ctx, s, raw, &p); e != nil {
			t.Fatal(e)
		}
	}
	return p, raw
}

func TestOrgFixedCensusClosesRealDriftAndRestartsWithNormalIncremental(t *testing.T) {
	ctx := gh.WithOrgID(t.Context(), 42)
	path := filepath.Join(t.TempDir(), "native.db")
	st := sliceArchive(t, path)
	defer func() { st.Close() }()
	if _, e := st.EnableRecordEfficiency(ctx, sliceOld); e != nil {
		t.Fatal(e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t, duplicate: true}}, issueIDs: []int{1, 2, 3, 4, 5, 6}, tail: true}
	client := f.client()
	app := New()
	begin := time.Now().UTC().Add(-3 * time.Minute)
	var phases []string
	var opening string
	var frozenAt int
	for n := 0; n < 120; n++ {
		now := begin.Add(time.Duration(n) * time.Second)
		if e := app.orgSliceAt(ctx, st, client, sliceRepo, now); e != nil {
			t.Fatalf("turn %d: %v", n, e)
		}
		p, raw := fixedCheck(t, st)
		if p.Fixed != nil {
			if !slices.Contains(phases, p.Fixed.Phase) {
				phases = append(phases, p.Fixed.Phase)
				st.Close()
				st = sliceArchive(t, path)
			}
			var old orgSliceState
			json.Unmarshal([]byte(raw), &old)
			if old.Fixed != nil || old.Lanes[0].Done || old.Lanes[1].Done {
				t.Fatal("unrunnable predecessor projection", old)
			}
			if opening == "" {
				opening = p.Fixed.Identity
				frozenAt = len(f.history)
				f.duplicate = false
			}
			if marker, _ := st.AnalyticsState(ctx, "core_baseline_verified:"+sliceRepo.FullName); marker == "1" {
				t.Fatal("unverified identity/payload census published source coverage")
			}
		}
		if opening != "" && p.Fixed == nil && p.Through != "" {
			break
		}
	}
	p, _ := fixedCheck(t, st)
	if p.Fixed != nil || p.Through == "" || opening == "" || !slices.Contains(phases, "catchup") {
		t.Fatalf("cohort did not reach real ordinary completion: %v %+v", phases, p)
	}
	if f.fullPages != 4 {
		t.Fatal("chased post-cutoff tail", f.fullPages)
	}
	if after := f.history[frozenAt:]; len(after) != 1 || after[0] != 6 {
		t.Fatalf("unexpected post-frontier acquisitions %v", after)
	}
	if sliceCount(t, st, "select count(*) from analytics_coverage where complete=1 and issues=6 and pull_requests=1") != 1 {
		t.Fatal("ordinary source did not verify final history")
	}
	for n := 0; n < 5; n++ {
		if e := app.orgSliceAt(ctx, st, client, sliceRepo, time.Now().UTC().Add(time.Hour)); e != nil {
			t.Fatal(e)
		}
	}
	key := fmt.Sprintf("org_first_verified_incremental_v1:%d:%s", sliceRepo.ID, p.Generation)
	if raw, _ := st.AnalyticsState(ctx, key); raw == "" {
		t.Fatal("verified distinct ordinary incremental missing")
	}
}
func TestOrgFixedCensusRefusesEarlyTerminalAndDuplicateIdentity(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		st := sliceArchive(t, filepath.Join(t.TempDir(), "native.db"))
		start := time.Now()
		f := frontierStart(sliceRepo, sliceOld, start)
		ctx := t.Context()
		one := gh.OrgFrontierMember{Number: 1, Node: "I_1", Created: sliceOld}
		next := one
		if !duplicate {
			next.Number = 2
			next.Node = "I_2"
		}
		if e := st.WithTx(ctx, func(tx *store.Store) error {
			if e := f.capture(ctx, tx, 0, gh.OrgFrontierPage{Members: []gh.OrgFrontierMember{one}, More: true, After: "p2", Total: 3}, start); e != nil {
				return e
			}
			return f.capture(ctx, tx, 0, gh.OrgFrontierPage{Members: []gh.OrgFrontierMember{next}, Total: 3}, start)
		}); e != nil {
			t.Fatal(e)
		}
		if f.Attempt != 2 || f.Phase != "first" {
			t.Fatal("incomplete or repeated identity accepted", f)
		}
		st.Close()
	}
}

func TestOrgFixedRollbackKeepsOriginalAndLegacyProgress(t *testing.T) {
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer st.Close()
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Lanes[0].Done = true
	p.Lanes[1].Done = true
	p.Lanes[0].Members = 1
	p.Lanes[0].Total = 2
	if e := st.WithTx(ctx, func(tx *store.Store) error { return p.openFixed(ctx, tx, time.Now().UTC(), "provider_count_mismatch") }); e != nil {
		t.Fatal(e)
	}
	fixed, raw := fixedCheck(t, st)
	if fixed.Fixed == nil {
		t.Fatal("missing fixed checkpoint")
	}
	// Exact predecessor JSON decode/encode ignores the private scheduler field;
	// any committed genuine legacy progress must supersede its runnable projection.
	var legacy orgSliceState
	if e := json.Unmarshal([]byte(raw), &legacy); e != nil {
		t.Fatal(e)
	}
	if legacy.Fixed != nil || legacy.Lanes[0].Done || legacy.Lanes[1].Done || legacy.Generation == p.Generation {
		t.Fatal("invalid predecessor projection", legacy)
	}
	legacy.Lanes[0].Pending = []int{11}
	legacy.Lanes[0].Total = 2
	if e := st.WithTx(ctx, func(tx *store.Store) error { return legacy.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	restored, _ := fixedCheck(t, st)
	if restored.Fixed != nil || !slices.Equal(restored.Lanes[0].Pending, []int{11}) {
		t.Fatal("older writer overwritten")
	}
	witness, _ := st.AnalyticsState(ctx, fixed.Fixed.pkey("paused_on_legacy_advance"))
	if witness == "" {
		t.Fatal("unrecorded interrupted fixed checkpoint")
	}
}

func TestOrgFixedReplacesDisappearedMemberWithoutWithdrawal(t *testing.T) {
	ctx := gh.WithOrgID(t.Context(), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer st.Close()
	if _, e := st.EnableRecordEfficiency(ctx, sliceOld); e != nil {
		t.Fatal(e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}, nodes: map[int]string{1: "I_pre_transfer"}}
	base := time.Now().UTC().Add(-time.Hour)
	p := orgNewSlice(sliceRepo, base.Format(time.RFC3339Nano))
	p.Lanes[0].Done = true
	p.Lanes[1].Done = true
	p.Lanes[0].Total = 7
	pin := gh.WithOrgRepository(ctx, sliceRepo)
	if e := st.WithTx(pin, func(tx *store.Store) error { return p.openFixed(pin, tx, base, "provider_count_mismatch") }); e != nil {
		t.Fatal(e)
	}
	app := New()
	client := f.client()
	reconciled := false
	for i := 0; i < 125; i++ {
		at := time.Now().UTC().Add(time.Duration(2*i) * time.Minute)
		if e := app.orgSliceAt(ctx, st, client, sliceRepo, at); e != nil {
			t.Fatalf("turn %d: %v", i, e)
		}
		observed, _ := fixedCheck(t, st)
		if observed.Fixed != nil && observed.Fixed.Attempt > 1 {
			delete(f.nodes, 1)
			reconciled = true
		}
		if observed.Fixed == nil && observed.Through != "" {
			break
		}
	}
	final, _ := fixedCheck(t, st)
	if !reconciled || final.Fixed != nil || final.Through == "" {
		t.Fatalf("changed parent blocked regular collection %+v %+v", final, final.Fixed)
	}
	if sliceCount(t, st, "select count(*) from analytics_collection_state where name glob 'org_history_frontier_reassessment_v1:*'") != 1 {
		t.Fatal("lost historical assessment")
	}
}

func TestOrgFixedCatchupExclusionReleaseWithoutNewEdit(t *testing.T) {
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer st.Close()
	if _, e := st.EnableRecordEfficiency(ctx, sliceOld); e != nil {
		t.Fatal(e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	if _, e := st.DB().Exec("insert into thread_exclusions values(?,4,'issue',500,'old',?,'owner_requested','fixture')", sliceRepo.FullName, sliceOld); e != nil {
		t.Fatal(e)
	}
	// Catch-up has one previously unseen post-cutoff number reserved. The owner
	// exclusion causes the normal hydration to acknowledge without storing data.
	now := time.Now().UTC()
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Fixed = frontierStart(sliceRepo, sliceOld, now)
	p.Fixed.Phase = "catchup"
	p.Lanes[0] = orgSliceLane{Owed: 1, Members: 2, Total: 3}
	p.Lanes[1] = orgSliceLane{}
	ctx = context.WithValue(ctx, orgPayloadWitnessKey{}, &orgPayloadWitnesses{})
	if e := p.applied(ctx, st, 0, []int{4}); e != nil {
		t.Fatal(e)
	}
	w := orgReleasedFrontierParent{Repo: sliceRepo, Kind: 0, Number: 4}
	orig, e := st.AnalyticsState(ctx, w.key())
	if e != nil || orig == "" {
		t.Fatal("catch-up lost exclusion-only duty", e)
	}
	if _, e = st.DB().Exec("delete from thread_exclusions where repository=? and number=4", sliceRepo.FullName); e != nil {
		t.Fatal(e)
	}
	current, _ := fixedCheck(t, st)
	if handled, e := New().releasedFrontierSource(ctx, st, f.client(), &current, now.Add(time.Hour)); e != nil || !handled {
		t.Fatal(handled, e)
	}
	raw, e := st.AnalyticsState(ctx, w.key())
	if e != nil || raw != "" || sliceCount(t, st, "select count(*) from threads where number=4") != 1 {
		t.Fatal("unreleased or missing parent", raw, e)
	}
	if !slices.Equal(f.history, []int{4}) {
		t.Fatal("repair did not use real complete history", f.history)
	}
}

func TestOrgFixedJournalRechecksTargetMutatedBehindAuditPage(t *testing.T) {
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer st.Close()
	if _, e := st.EnableRecordEfficiency(ctx, sliceOld); e != nil {
		t.Fatal(e)
	}
	if _, e := st.EnableChangeContract(ctx, store.ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	app := New()
	client := f.client()
	for i := 0; i < 15 && sliceCount(t, st, "select count(*) from analytics_coverage where complete=1") == 0; i++ {
		if e := app.orgSlice(ctx, st, client, sliceRepo); e != nil {
			t.Fatal(e)
		}
	}
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Fixed = frontierStart(sliceRepo, sliceOld, time.Now().UTC())
	p.Fixed.Phase = "recorded"
	p.Fixed.Lanes[0] = orgFrontierLane{First: 1, Digested: 1, Accepted: 1}
	var id int64
	if e := st.DB().QueryRow("select id from threads where number=1").Scan(&id); e != nil {
		t.Fatal(e)
	}
	m := orgFixedMember{Attempt: 1, Compared: true, Outcome: "full_history_applied", LocalThreadID: id, Member: gh.OrgFrontierMember{Number: 1, Node: "I_1", Created: sliceOld}}
	tx := func(callback func(*store.Store) error) {
		t.Helper()
		if e := st.WithTx(ctx, callback); e != nil {
			t.Fatal(e)
		}
	}
	tx(func(s *store.Store) error { return saveFrontierMember(ctx, s, p.Fixed.key(0, 1), m) })
	tx(func(s *store.Store) error { return p.Fixed.checkRetained(ctx, s, &p) })
	if p.Fixed.Phase != "audit" {
		t.Fatal("native change contract not used", p.Fixed)
	}
	tx(func(s *store.Store) error { return p.Fixed.auditRetainedPage(ctx, s, &p) })
	if _, e := st.DB().Exec("delete from threads where id=?", id); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 30 && p.Fixed.Phase == "audit"; i++ {
		tx(func(s *store.Store) error { return p.Fixed.auditRetainedPage(ctx, s, &p) })
	}
	if p.Fixed.Phase != "hydrate" || !slices.Equal(p.Lanes[0].Pending, []int{1}) {
		t.Fatal("purged parent escaped journal audit", p.Fixed, p.Lanes[0])
	}
}

func TestOrgFixedCatchupAuditsPositiveLaterPurgedParent(t *testing.T) {
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer st.Close()
	if _, e := st.EnableRecordEfficiency(ctx, sliceOld); e != nil {
		t.Fatal(e)
	}
	wire := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Fixed = frontierStart(sliceRepo, sliceOld, time.Now().UTC())
	p.Fixed.Phase = "catchup"
	p.Lanes[0] = orgSliceLane{Members: 2, Total: 3, Owed: 1}
	p.Lanes[1] = orgSliceLane{}
	ctx = context.WithValue(ctx, orgPayloadWitnessKey{}, &orgPayloadWitnesses{})
	if e := orgHydrate(ctx, st, wire.client(), sliceRepo, "example", "project", 0, []int{4}); e != nil {
		t.Fatal(e)
	}
	if e := p.applied(ctx, st, 0, []int{4}); e != nil {
		t.Fatal(e)
	}
	if _, e := st.DB().Exec("delete from threads where number=4"); e != nil {
		t.Fatal(e)
	}
	resumed, _ := fixedCheck(t, st)
	resumed.Lanes[0].Done = true
	resumed.Lanes[1].Done = true
	if e := st.WithTx(ctx, func(tx *store.Store) error { return resumed.advance(ctx, tx, 0) }); e != nil {
		t.Fatal(e)
	}
	resumed, _ = fixedCheck(t, st)
	if marker, _ := st.AnalyticsState(ctx, "core_baseline_verified:"+sliceRepo.FullName); marker == "1" {
		t.Fatal("unretained catch-up parent published a positive marker")
	}
	if !slices.Equal(resumed.Lanes[0].Pending, []int{4}) || resumed.Lanes[0].Done || resumed.Fixed.Phase != "catchup" {
		t.Fatal("missing post-cutoff parent escaped audit", resumed)
	}
	if e := New().orgSliceAt(ctx, st, wire.client(), sliceRepo, time.Now().UTC().Add(time.Hour)); e != nil {
		t.Fatal(e)
	}
	if sliceCount(t, st, "select count(*) from threads where number=4") != 1 {
		t.Fatal("repaired catch-up parent still absent")
	}
}
