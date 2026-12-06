package cli

import (
	"context"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgFixedPreparationAdmittedOnlyBySingleApprovedTurn(t *testing.T) {
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "native.db"))
	defer st.Close()
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Lanes[0].Done = true
	p.Lanes[1].Done = true
	if e := st.WithTx(ctx, func(tx *store.Store) error { return p.openFixed(ctx, tx, time.Now().UTC(), "provider_count_mismatch") }); e != nil {
		t.Fatal(e)
	}
	pending, e := orgKnownPendingParents(ctx, st, []gh.OrgRepository{sliceRepo})
	if e != nil || len(pending) != 1 || pending[0] != sliceRepo {
		t.Fatal("previously sealed source work not scheduled", pending, e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	client := f.client()
	app := New()
	bounded := context.WithValue(ctx, orgOnlyPendingLane{}, true)
	measure := &orgHistoryAttempt{}
	bounded = context.WithValue(bounded, orgHistoryBatchKey{}, measure)
	if e = app.orgSlice(context.WithValue(bounded, orgPairCommitKey{}, &orgPairCommit{}), st, client, sliceRepo); e != nil || f.fullPages != 0 || measure.fixedSteps != 0 {
		t.Fatal("pair spent entitlement on a census", e)
	}
	if e = app.orgSlice(bounded, st, client, sliceRepo); e != nil || f.fullPages != 1 || measure.fixedSteps != 1 {
		t.Fatal("single turn omitted durable source step", f.fullPages, measure, e)
	}
}

func TestOrgSingleFundedTurnReportsPrecreditedHydratePage(t *testing.T) {
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer st.Close()
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Fixed = frontierStart(sliceRepo, sliceOld, time.Now().UTC())
	p.Fixed.Phase = "hydrate"
	p.Lanes[1].Done = true
	m := orgFixedMember{Attempt: 1, Compared: true, Outcome: "full_history_applied", LocalThreadID: 99, Member: gh.OrgFrontierMember{Number: 1, Node: "I_1", Created: sliceOld}}
	p.Fixed.Lanes[0] = orgFrontierLane{First: 1, Second: 1, Digested: 1, Accepted: 1}
	if e := st.WithTx(ctx, func(tx *store.Store) error {
		if e := saveFrontierMember(ctx, tx, p.Fixed.key(0, 1), m); e != nil {
			return e
		}
		return p.save(ctx, tx)
	}); e != nil {
		t.Fatal(e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}}
	measure := &orgHistoryAttempt{}
	ctx = context.WithValue(context.WithValue(ctx, orgOnlyPendingLane{}, true), orgHistoryBatchKey{}, measure)
	if e := New().orgSlice(ctx, st, f.client(), sliceRepo); e != nil || measure.fixedSteps != 1 || len(f.history) != 0 {
		t.Fatal("precredited page did not report committed advancement", measure, e)
	}
	fresh, _ := fixedCheck(t, st)
	if fresh.Fixed.Phase != "finalize" {
		t.Fatal(fresh.Fixed.Phase)
	}
}
