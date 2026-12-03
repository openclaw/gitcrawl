package github

import "context"

type orgContentTurn struct{ candidate *orgQuotaAttempt }
type orgContentTurnKey struct{}

// Unlike graphQLQuotaProbeKey this is provenance only: the preliminary history
// quota read is itself guarded and charged exactly as before.
type orgQuotaOnlyKey struct{}

// DiscardOrgContent withdraws positive planning evidence without dropping the
// raw observations needed for billing and known-floor deferral. In particular,
// an operation may fail before credential selection or any HTTP dispatch.
func (c *Client) DiscardOrgContent() {
	if b := c.orgBalance; b != nil {
		b.mu.Lock()
		b.discardContent()
		b.mu.Unlock()
	}
}

func (b *orgObservedBalance) discardContent() {
	if b.turn != nil {
		b.turn.candidate = nil
	}
	if a := b.graphql; a != nil {
		a.completed = false
		a.superseded = true
	}
}

// Only a semantically accepted nonempty page or complete history batch offers
// its own last content receipt. A late decoder cannot offer a replaced attempt.
func (a *orgQuotaAttempt) offer(ctx context.Context) {
	t, _ := ctx.Value(orgContentTurnKey{}).(*orgContentTurn)
	if t == nil || a == nil || a.balances == nil || a.lane == "quota_probe" || a.lane == "actors" || ctx.Err() != nil {
		return
	}
	b := a.balances
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.turn == t && b.graphql == a && !a.superseded {
		t.candidate = a
	}
}

// RunOrgContentTurn publishes only after the selected writer has accepted and
// persisted the operation. Beginning even a failed or idle turn retires prior
// credit. Auxiliary reads can replace the latest attempt, never endorse one.
func (c *Client) RunOrgContentTurn(ctx context.Context, run func(context.Context) error) error {
	b := c.orgBalance
	if b == nil {
		return run(ctx)
	}
	t := new(orgContentTurn)
	b.mu.Lock()
	b.discardContent()
	b.turn = t
	b.mu.Unlock()
	accepted := false
	defer func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.turn == t {
			if a := t.candidate; accepted && ctx.Err() == nil && a != nil && a == b.graphql && !a.superseded {
				a.completed = true
			}
			b.turn = nil
		}
	}()
	err := run(context.WithValue(ctx, orgContentTurnKey{}, t))
	accepted = err == nil // a panic/abandoned callback never publishes
	return err
}
