package github

import (
	"crypto/sha256"
	"time"
)

// OrgResourceDecision describes only facts already known at the scheduler read.
// Nil spendable is unknown; a measured zero is meaningful.
type OrgResourceDecision struct {
	State     string    `json:"state"`
	Lane      string    `json:"lane,omitempty"`
	Spendable *int      `json:"spendable,omitempty"`
	ResetAt   time.Time `json:"raw_reset_at,omitzero"`
}

type OrgHeadroomDecision struct {
	Core              OrgResourceDecision `json:"core"`
	GraphQL           OrgResourceDecision `json:"graphql"`
	AttemptScopeMatch *bool               `json:"resource_attempt_credentials_match,omitempty"`
	GuardResetMatch   *bool               `json:"graphql_guard_reset_match,omitempty"`
	GuardScopeMatch   *bool               `json:"graphql_guard_credential_match,omitempty"`
}

// OrgExpansionHeadroom is advisory scheduling evidence, never admission.
func (c *Client) OrgExpansionHeadroom(now time.Time) (core, graphql int, ok bool) {
	core, graphql, ok, _ = c.OrgExpansionDecision(now)
	return
}

// OrgExpansionDecision samples the same local state once for both planning and
// reporting. The planner historically compares reset and resource, not tokens;
// expose any observable discrepancy without changing that policy here.
func (c *Client) OrgExpansionDecision(now time.Time) (core, graphql int, ok bool, d OrgHeadroomDecision) {
	b := c.orgBalance
	if b == nil || !c.orgExpansion {
		d.Core.State, d.GraphQL.State = "unavailable", "unavailable"
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	describe := func(a *orgQuotaAttempt, discarded bool) OrgResourceDecision {
		if a == nil {
			if discarded {
				return OrgResourceDecision{State: "scope_changed"}
			}
			return OrgResourceDecision{State: "missing"}
		}
		r := OrgResourceDecision{Lane: a.lane, State: a.state, ResetAt: a.window.ResetAt}
		w := a.window
		if w.ObservedAt.IsZero() {
			if r.State == "" {
				r.State = "unknown"
			}
			return r
		}
		// The accepted window, never the diagnostic label, determines planning.
		r.State = "observed"
		if now.Before(w.ObservedAt) || now.Sub(w.ObservedAt) > orgQuotaFreshness || !w.ResetAt.After(now) {
			r.State = "stale"
		}
		return r
	}
	d.Core, d.GraphQL = describe(b.core, b.coreDiscarded), describe(b.graphql, b.graphqlDiscarded)
	spend := func(a *orgQuotaAttempt, r *OrgResourceDecision, remaining int) (int, bool) {
		if r.State != "observed" {
			return 0, false
		}
		w := a.window
		floor, err := c.reserve.floor(RateLimitSnapshot{Limit: w.Limit, Remaining: remaining, ResetAt: w.ResetAt})
		if err != nil {
			r.State = "invalid_floor"
			return 0, false
		}
		n := max(0, remaining-floor)
		r.Spendable = &n
		return n, true
	}
	if b.core != nil && b.graphql != nil {
		same := b.core.scope == b.graphql.scope
		d.AttemptScopeMatch = &same
	}
	var cok, gok bool
	if b.core != nil {
		core, cok = spend(b.core, &d.Core, b.core.window.Remaining)
	}
	if a := b.graphql; a != nil && !a.window.ResetAt.IsZero() {
		c.reserve.mu.Lock()
		q := c.reserve.graphqlObserved
		token := c.reserve.graphqlToken
		c.reserve.mu.Unlock()
		if q.Resource == "graphql" && !q.ResetAt.IsZero() {
			match := a.window.ResetAt.Equal(q.ResetAt)
			d.GuardResetMatch = &match
			scope := sha256.Sum256([]byte(token)) == a.scope
			d.GuardScopeMatch = &scope
			if match {
				graphql, gok = spend(a, &d.GraphQL, min(a.window.Remaining, q.Remaining))
				if !scope && gok {
					d.GraphQL.State = "guard_scope_mismatch"
					d.GraphQL.Spendable = nil
				}
			} else if d.GraphQL.State == "observed" {
				d.GraphQL.State = "guard_reset_mismatch"
			}
		} else if d.GraphQL.State == "observed" {
			d.GraphQL.State = "guard_unknown"
		}
	}
	if !cok || !gok {
		return 0, 0, false, d
	}
	return core, graphql, true, d
}
