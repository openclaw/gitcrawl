package github

import "time"

// OrgExpansionAtKnownFloor only advises deferral. Unlike positive headroom,
// a fresh observation for either required resource suffices to stop hydration.
// A false result never admits a request; dispatch still enforces both reserves.
func (c *Client) OrgExpansionAtKnownFloor(now time.Time) bool {
	b := c.orgBalance
	if !c.orgExpansion || b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	atFloor := func(a *orgQuotaAttempt) bool {
		// Dispatch replaces the matching resource's attempt before its reply,
		// and discards both resources when the credential changes.
		if a == nil {
			return false
		}
		w := a.window
		if w.ObservedAt.IsZero() || now.Before(w.ObservedAt) || now.Sub(w.ObservedAt) > orgQuotaFreshness || !w.ResetAt.After(now) {
			return false
		}
		floor, err := c.reserve.floor(RateLimitSnapshot{Limit: w.Limit, Remaining: w.Remaining, ResetAt: w.ResetAt})
		return err == nil && w.Remaining <= floor
	}
	return atFloor(b.graphql) || atFloor(b.core)
}
