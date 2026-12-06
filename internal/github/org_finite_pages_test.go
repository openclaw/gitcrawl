package github

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"
)

func TestFiniteParentReservationUsesCurrentCostOfHistoryAndPRBacking(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	scope := sha256.Sum256([]byte("fixture"))
	now := time.Now()
	p := &finitePermit{scope: scope, from: now, until: now.Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	ctx = context.WithValue(ctx, finitePermitKey{}, p)
	if !FiniteParentReservationAllowed(ctx, 16, true) {
		t.Fatal("fresh headroom rejected")
	}
	lower := func(resource string, room int) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.observeLower(scope, RateLimitSnapshot{Resource: resource, Limit: 20000, Remaining: 10000 + room, ResetAt: now.Add(time.Hour)}, now)
	}
	lower("core", 19)
	if FiniteParentReservationAllowed(ctx, 16, true) || !FiniteParentReservationAllowed(ctx, 24, false) {
		t.Fatal("PR backing cost ignored or charged to issues")
	}
	lower("graphql", 21)
	if !FiniteParentReservationAllowed(ctx, 24, false) {
		t.Fatal("complete minimum graph budget refused")
	}
	lower("graphql", 20)
	if FiniteParentReservationAllowed(ctx, 24, false) {
		t.Fatal("missing final guarded version check allowed a reservation")
	}
	lower("graphql", 15)
	if !FiniteReservationAllowed(ctx) || FiniteParentReservationAllowed(ctx, 24, false) {
		t.Fatal("shared balance below ordinary payload estimate allowed new debt")
	}
}
