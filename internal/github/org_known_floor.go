package github

import "time"

// A fresh raw floor in either resource suffices to defer hydration. An
// optimistic GraphQL reply cannot cancel a comparable guarded floor.
func (c *Client) OrgExpansionAtKnownFloor(now time.Time) bool {
	b := c.orgBalance
	if !c.orgExpansion || b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, a := range []*orgQuotaAttempt{b.core, b.graphql} {
		if a == nil || !orgFresh(a.window.ObservedAt, now) {
			continue
		}
		w := a.window
		n, floor, ok := c.reserve.orgSpend(RateLimitSnapshot{Limit: w.Limit, Remaining: w.Remaining, ResetAt: w.ResetAt}, now)
		if !ok {
			continue
		}
		if n == 0 {
			return true
		}
		if a == b.graphql {
			n, _, ok := c.orgGraphQLSpend(a, now, &OrgHeadroomDecision{}, floor)
			if ok && n == 0 {
				return true
			}
		}
	}
	return false
}
