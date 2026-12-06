package cli

import (
	"context"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"testing"
	"time"
)

func TestClosedCohortTailUsesRealAcquisitionAndCatchup(t *testing.T) {
	s, w, pace := closedSlotFixture(t, []gh.OrgRepository{sliceRepo})
	wire := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	c := wire.client()
	ctx := gh.WithOrgID(t.Context(), 42)
	p, _ := fixedCheck(t, s)
	p.Fixed.Phase = "hydrate"
	p.Fixed.Lanes[0] = orgFrontierLane{First: 1, Second: 1, Digested: 1}
	p.Lanes[0] = orgSliceLane{Pending: []int{4}, Total: 1, End: true}
	p.Lanes[1] = orgSliceLane{Done: true, End: true}
	m := orgFixedMember{Attempt: 1, Compared: true, Member: gh.OrgFrontierMember{Number: 4, Node: "I_4", Created: sliceOld}}
	if e := s.WithTx(ctx, func(tx *store.Store) error {
		if e := saveFrontierMember(ctx, tx, p.Fixed.key(0, 4), m); e != nil {
			return e
		}
		return p.save(ctx, tx)
	}); e != nil {
		t.Fatal(e)
	}
	app := New()
	pace.remainingTurns = 1
	used, e := app.closedCohortSlot(ctx, s, w, []gh.OrgRepository{sliceRepo}, pace, func(step context.Context, r gh.OrgRepository) error { return app.orgSlice(step, s, c, r) })
	if e != nil || used.applied != 1 || len(wire.history) != 1 || wire.history[0] != 4 {
		t.Fatal("genuine final parent omitted", used, wire.history, e)
	}
	active, _ := fixedCheck(t, s)
	if active.Fixed.Phase != "finalize" {
		t.Fatal(active.Fixed.Phase)
	}
	active.Fixed.Phase = "catchup"
	active.Lanes = [2]orgSliceLane{}
	active.Started = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)
	active.Scanned = sliceOld
	if e = s.WithTx(ctx, func(tx *store.Store) error { return active.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	pending, e := orgKnownPendingParents(ctx, s, []gh.OrgRepository{sliceRepo})
	if e != nil || len(pending) != 1 {
		t.Fatal(pending, e)
	}
	used, e = app.closedCohortSlot(context.WithValue(ctx, orgOnlyPendingLane{}, true), s, w, pending, pace, func(step context.Context, r gh.OrgRepository) error { return app.orgSlice(step, s, c, r) })
	if e != nil || used.fixedSteps < 1 || len(wire.history) != 1 {
		t.Fatal("catch-up discovery skipped or repeated acquisition", used, wire.history, e)
	}
	a, _ := fixedCheck(t, s)
	if len(a.Lanes[0].Pending)+len(a.Lanes[1].Pending) == 0 {
		t.Fatal("genuine update page was not staged")
	}
}
