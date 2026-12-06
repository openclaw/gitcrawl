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
	observedFrom      time.Time
	credentialScope   [32]byte            // internal identity of this exact planning observation
	Core              OrgResourceDecision `json:"core"`
	GraphQL           OrgResourceDecision `json:"graphql"`
	AttemptScopeMatch *bool               `json:"resource_attempt_credentials_match,omitempty"`
	ValidUntil        time.Time           `json:"valid_until,omitzero"`
	GuardResetMatch   *bool               `json:"graphql_guard_reset_match,omitempty"`
	GuardScopeMatch   *bool               `json:"graphql_guard_credential_match,omitempty"`
}

// OrgExpansionHeadroom is advisory scheduling evidence, never admission.
func (c *Client) OrgExpansionHeadroom(now time.Time) (core, graphql int, ok bool) {
	core, graphql, ok, _ = c.OrgExpansionDecision(now)
	return
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func orgFresh(at, now time.Time) bool {
	return !at.IsZero() && !now.Before(at) && now.Sub(at) <= orgQuotaFreshness
}

func (r *rateLimitReserve) orgSpend(q RateLimitSnapshot, now time.Time) (int, int, bool) {
	if q.Limit <= 0 || q.Remaining < 0 || q.Remaining > q.Limit || !q.ResetAt.After(now) {
		return 0, 0, false
	}
	floor, err := r.floor(q)
	return max(0, q.Remaining-floor), floor, err == nil
}

// The raw receipt, current guard and this dispatch's post-reservation budget
// impose simultaneous ceilings, never refill credit. A history balance without
// a limit needs the actual dispatch budget to establish its protected floor.
func (c *Client) orgGraphQLSpend(a *orgQuotaAttempt, now time.Time, d *OrgHeadroomDecision, rawFloor int) (int, time.Time, bool) {
	r := &d.GraphQL
	c.reserve.mu.Lock()
	q, at, token := c.reserve.graphqlObserved, c.reserve.graphqlObservedAt, c.reserve.graphqlToken
	c.reserve.mu.Unlock()
	if q.Resource != "graphql" || q.ResetAt.IsZero() {
		r.State = "guard_unknown"
		return 0, time.Time{}, false
	}
	match := q.ResetAt.Equal(a.window.ResetAt)
	scope := token != "" && sha256.Sum256([]byte(token)) == a.scope
	d.GuardResetMatch, d.GuardScopeMatch = &match, &scope
	if !scope {
		r.State = "guard_scope_mismatch"
		return 0, time.Time{}, false
	}
	if !q.ResetAt.After(now) || !orgFresh(at, now) {
		r.State = "guard_stale"
		return 0, time.Time{}, false
	}
	until := earlier(q.ResetAt, at.Add(orgQuotaFreshness))
	remaining, floor := min(a.window.Remaining, q.Remaining), rawFloor
	if budget := a.budget; budget.Resource != "" {
		_, f, ok := c.reserve.orgSpend(budget, now)
		if !ok || budget.Resource != "graphql" || !orgFresh(a.budgetAt, now) {
			r.State = "invalid_budget"
			return 0, time.Time{}, false
		}
		remaining, floor = min(remaining, budget.Remaining), max(floor, f)
		until = earlier(until, earlier(budget.ResetAt, a.budgetAt.Add(orgQuotaFreshness)))
		if q.Limit == 0 {
			q.Limit = budget.Limit
		}
	}
	_, f, ok := c.reserve.orgSpend(q, now)
	if !ok {
		r.State = "invalid_guard"
		return 0, time.Time{}, false
	}
	return max(0, remaining-max(floor, f)), until, true
}

// OrgExpansionDecision samples local state only. Different future resets need
// not describe the same period: plan only in their intersection.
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
		if !orgFresh(w.ObservedAt, now) || !w.ResetAt.After(now) {
			r.State = "stale"
		}
		return r
	}
	d.Core, d.GraphQL = describe(b.core, b.coreDiscarded), describe(b.graphql, b.graphqlDiscarded)
	spend := func(a *orgQuotaAttempt, r *OrgResourceDecision) (int, int, bool) {
		if r.State != "observed" {
			return 0, 0, false
		}
		w := a.window
		n, f, ok := c.reserve.orgSpend(RateLimitSnapshot{Limit: w.Limit, Remaining: w.Remaining, ResetAt: w.ResetAt}, now)
		if !ok {
			r.State = "invalid_floor"
		}
		return n, f, ok
	}
	if b.core != nil && b.graphql != nil {
		same := b.core.scope == b.graphql.scope
		d.AttemptScopeMatch = &same
	}
	core, _, cok := spend(b.core, &d.Core)
	if cok {
		n := core
		d.Core.Spendable = &n
	}
	_, rawFloor, gok := spend(b.graphql, &d.GraphQL)
	var until time.Time
	if gok {
		graphql, until, gok = c.orgGraphQLSpend(b.graphql, now, &d, rawFloor)
		// A full rolling guard can prove a floor, but is never a substitute
		// for this content dispatch's reservation and accepted pinned probe.
		a := b.graphql
		w := a.probe.window
		switch {
		case a.lane == "quota_probe":
			d.GraphQL.State, gok = "quota_probe_only", false
		case !a.completed:
			d.GraphQL.State, gok = "content_incomplete", false
		case a.budget.Resource != "graphql" || a.probe.scope != a.scope || !orgFresh(w.ObservedAt, now) || !w.ResetAt.After(now) || w.Limit != a.budget.Limit || w.Remaining < a.budget.Remaining:
			d.GraphQL.State, gok = "unproven_budget", false
		default:
			until = earlier(until, earlier(w.ResetAt, w.ObservedAt.Add(orgQuotaFreshness)))
		}
		if gok {
			n := graphql
			d.GraphQL.Spendable = &n
		}
	}
	if !cok || !gok || !*d.AttemptScopeMatch {
		return 0, 0, false, d
	}
	for _, a := range []*orgQuotaAttempt{b.core, b.graphql} {
		until = earlier(until, earlier(a.window.ResetAt, a.window.ObservedAt.Add(orgQuotaFreshness)))
	}
	d.ValidUntil = until
	d.credentialScope = b.graphql.scope
	d.observedFrom = earlier(earlier(b.core.window.ObservedAt, b.graphql.window.ObservedAt), earlier(b.graphql.budgetAt, b.graphql.probe.window.ObservedAt))
	return core, graphql, true, d
}
