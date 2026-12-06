package cli

import (
	"context"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"testing"
	"time"
)

func TestFiniteLargestFrontierGetsFirstAvailableSeatAndOtherBaseTurnsKeepRotation(t *testing.T) {
	f := &finiteHistory{largestID: 3, turn: 2, lastFair: 1}
	picks := []finitePick{{repo: gh.OrgRepository{ID: 1}, remaining: 20}, {repo: gh.OrgRepository{ID: 2}, remaining: 9}, {repo: gh.OrgRepository{ID: 3}, remaining: 1000}}
	if got, priority := f.selectAvailable(picks, false); !priority || got.repo.ID != 3 || f.turn != 2 {
		t.Fatal(got, priority, f.turn)
	}
	if got, priority := f.selectAvailable(picks[:2], false); priority || got.repo.ID != 2 || f.turn != 3 || f.lastFair != 2 {
		t.Fatal(got, priority, f.turn, f.lastFair)
	}
	if got, priority := f.selectAvailable(picks[:2], true); priority || got.repo.ID != 1 || f.turn != 3 || f.lastFair != 2 {
		t.Fatal("extra seat changed base rotation", got, f.turn, f.lastFair)
	}
}

func TestFiniteOptionalPlannerNeverHidesIndependentSourceFailure(t *testing.T) {
	now := time.Now()
	r := finiteResult{phase: finitePhase{Extra: true}}
	for _, bad := range []error{&gh.RequestError{Status: 500}, errors.New("unrelated transport failure")} {
		r.err = errors.Join(gh.ErrFiniteProviderYield, bad)
		reason := finiteOutcome(r.err, now)
		if reason != "source_deferred" || optionalSeatDeferral(r, reason) {
			t.Fatal("mixed failure bypassed source backoff", r.err, reason)
		}
	}
	r.err = errors.Join(gh.ErrFiniteProviderYield, context.Canceled)
	if !optionalSeatDeferral(r, finiteOutcome(r.err, now)) {
		t.Fatal("pure, unstarted optional refusal held back the base source")
	}
	r.phase.Reserved = 1
	if optionalSeatDeferral(r, finiteOutcome(r.err, now)) {
		t.Fatal("claimed source lost its normal backoff")
	}
}
