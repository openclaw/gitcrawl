package cli

import (
	"context"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
	"time"
)

func closedSlotFixture(t *testing.T, repos []gh.OrgRepository) (*store.Store, *orgWatch, orgPace) {
	t.Helper()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "native.db"))
	t.Cleanup(func() { s.Close() })
	ctx := t.Context()
	for _, r := range repos {
		p := orgNewSlice(r, sliceOld)
		p.Lanes[0].Done = true
		p.Lanes[1].Done = true
		if e := s.WithTx(ctx, func(tx *store.Store) error { return p.openFixed(ctx, tx, time.Now().UTC(), "provider_count_mismatch") }); e != nil {
			t.Fatal(e)
		}
	}
	now := time.Now()
	client := (&sliceFixture{t: t}).client().OrgExpansionClient()
	w := &orgWatch{org: "example", expansion: client}
	pace := orgPace{start: now, due: now.Add(2 * time.Minute), headroom: func(time.Time) (int, int, bool, gh.OrgHeadroomDecision) {
		return 32, 32, true, gh.OrgHeadroomDecision{ValidUntil: now.Add(time.Minute)}
	}}
	return s, w, pace
}
func TestClosedCensusCompletionChainsAuthenticatedPages(t *testing.T) {
	s, w, p := closedSlotFixture(t, []gh.OrgRepository{sliceRepo})
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	c := f.client()
	ctx := gh.WithOrgID(t.Context(), 42)
	a := New()
	st, e := a.closedCohortSlot(ctx, s, w, []gh.OrgRepository{sliceRepo}, p, func(step context.Context, r gh.OrgRepository) error { return a.orgSlice(step, s, c, r) })
	if e != nil || st.fixedSteps < 4 || f.fullPages != 4 || len(f.history) != 0 || st.turns > orgSlicesPerPoll/2 {
		t.Fatal("did not finish two genuine identity passes within the ordinary bound", st, f.fullPages, f.history, e)
	}
	p.due = time.Now().Add(orgPrimaryMargin + time.Second)
	st, e = a.closedCohortSlot(ctx, s, w, []gh.OrgRepository{sliceRepo}, p, func(context.Context, gh.OrgRepository) error { t.Fatal("started in primary reserve"); return nil })
	if e != nil || st.turns != 0 {
		t.Fatal(st, e)
	}
}
func TestClosedCensusRotationPersistsAndRespectsRemainingAllowance(t *testing.T) {
	second := gh.OrgRepository{FullName: "example/large", ID: 31, NodeID: "R31"}
	third := gh.OrgRepository{FullName: "example/short", ID: 42, NodeID: "R42"}
	all := []gh.OrgRepository{third, sliceRepo, second}
	s, w, p := closedSlotFixture(t, all)
	p.remainingTurns = 1
	want := []int64{17, 31, 42, 17}
	ctx := t.Context()
	for _, n := range want {
		got := int64(0)
		st, e := New().closedCohortSlot(ctx, s, w, all, p, func(step context.Context, r gh.OrgRepository) error { got = r.ID; return fixedStepCommitted(step, nil) })
		if e != nil || got != n || st.turns != 1 || st.fixedSteps != 1 {
			t.Fatal(n, got, st, e)
		}
	}
	// Denial, cooldown, and real provider errors are not masked by slot management.
	deny := errors.New("denied by admitted source")
	st, e := New().closedCohortSlot(ctx, s, w, all, p, func(context.Context, gh.OrgRepository) error { return deny })
	if e != deny || st.turns != 1 || st.fixedSteps != 0 {
		t.Fatal(st, e)
	}
	got, e := chooseClosedCohort(ctx, s, []gh.OrgRepository{third}, 0)
	if e != nil || got.repo != third {
		t.Fatal("returned non-admitted owner", got, e)
	}
}

func TestClosedCensusLocalFailureAllowsHealthyPayload(t *testing.T) {
	ctx := t.Context()
	other := gh.OrgRepository{FullName: "example/b", NodeID: "R55", ID: 55}
	s, w, pace := closedSlotFixture(t, []gh.OrgRepository{sliceRepo})
	pace.remainingTurns = 1
	p := orgNewSlice(other, sliceOld)
	p.Lanes[0].Pending = []int{9}
	if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	if e := s.SetAnalyticsState(ctx, orgFixedShadowKey(999), "broken unrelated unselected scope"); e != nil {
		t.Fatal(e)
	}
	repos := []gh.OrgRepository{sliceRepo, other}
	all, payload, e := orgPendingSelections(ctx, s, repos)
	if e != nil || len(all) != 2 || len(payload) != 1 || payload[0] != other {
		t.Fatal(all, payload, e)
	}
	app := New()
	fail := errors.New("local failed scope")
	used, e := app.closedCohortSlot(ctx, s, w, all, pace, func(context.Context, gh.OrgRepository) error { return fail })
	if used.turns != 1 || !app.localClosedSlotError(ctx, e) || app.localClosedSlotError(ctx, errOrgCooldown) || app.localClosedSlotError(ctx, &gh.RateLimitReserveError{}) {
		t.Fatal("incorrect failure scope", used, e)
	}
	var visited []gh.OrgRepository
	st, e := pace.turns(ctx, s, "fixture_regular_pending", payload, func(_ context.Context, r gh.OrgRepository) error { visited = append(visited, r); return nil })
	if e != nil || st.turns != 1 || len(visited) != 1 || visited[0] != other {
		t.Fatal("fixed return suppressed unrelated pending acquisition", e, visited, st)
	}
}
