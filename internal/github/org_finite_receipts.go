package github

import (
	"net/http"
	"time"
)

func (o *OrgFiniteProvider) decision(k string) { o.mu.Lock(); defer o.mu.Unlock(); o.decisionLocked(k) }
func (o *OrgFiniteProvider) decisionLocked(k string) {
	if o.decisions == nil {
		o.decisions = map[string]int64{}
	}
	o.decisions[k]++
}
func (o *OrgFiniteProvider) rememberVerified(scope [32]byte, resource string, v OrgQuotaWindow) {
	if o.verified == nil {
		o.verified = map[finiteBalanceKey]OrgQuotaWindow{}
	}
	key := finiteBalanceKey{scope, resource}
	if old := o.verified[key]; old.ObservedAt.After(v.ObservedAt) {
		return
	}
	o.verified[key] = v
	// A genuine lower account observation remains binding even when it
	// cannot fund a replacement permit, including free REST quota probes.
	o.observeLower(scope, RateLimitSnapshot{Resource: resource, Limit: v.Limit, Remaining: v.Remaining, ResetAt: v.ResetAt}, time.Now())
}
func (o *OrgFiniteProvider) seal(resp *http.Response, scope [32]byte, q RateLimitSnapshot) {
	now := time.Now()
	if resp == nil || resp.Request == nil || resp.StatusCode != http.StatusOK || q.Limit <= 0 || q.Remaining < 0 || q.Remaining > q.Limit || !q.ResetAt.After(now) {
		return
	}
	observation := catalogResponseObservation(OrgCatalogObservation{}, resp)
	a := &orgQuotaAttempt{scope: scope, balances: &o.receiptBook}
	if q.Resource == "core" && (observation.Resource != "core" || observation.Limit == nil || observation.Remaining == nil || *observation.Limit != q.Limit || *observation.Remaining != q.Remaining || !observation.ResetAt.Equal(q.ResetAt)) {
		return
	}
	stamp := a.receiptTime(resp, observation)
	if !orgFresh(stamp, time.Now()) {
		return
	}
	w := OrgQuotaWindow{q.Limit, q.Remaining, q.ResetAt, stamp}
	o.rememberVerified(scope, q.Resource, w)
	if capture, _ := resp.Request.Context().Value(finiteSharedGraphProbeKey{}).(*orgPinnedProbe); capture != nil && q.Resource == "graphql" {
		*capture = orgPinnedProbe{scope: scope, window: w}
	}
}
func (o *OrgFiniteProvider) verifiedPermit(c *Client, who [32]byte, allowed func() bool, now time.Time) *finitePermit {
	o.mu.Lock()
	defer o.mu.Unlock()
	core := o.verified[finiteBalanceKey{who, "core"}]
	graph := o.verified[finiteBalanceKey{who, "graphql"}]
	if !orgFresh(core.ObservedAt, now) || !orgFresh(graph.ObservedAt, now) {
		return nil
	}
	remaining := func(v OrgQuotaWindow, kind string) (int, bool) {
		n, _, ok := c.reserve.orgSpend(RateLimitSnapshot{Resource: kind, Limit: v.Limit, Remaining: v.Remaining, ResetAt: v.ResetAt}, now)
		return n, ok
	}
	coreRoom, ck := remaining(core, "core")
	graphRoom, gk := remaining(graph, "graphql")
	if !ck || !gk || min(coreRoom, graphRoom) < 128 {
		return nil
	}
	first := earlier(core.ObservedAt, graph.ObservedAt)
	end := earlier(earlier(core.ResetAt, graph.ResetAt), first.Add(orgQuotaFreshness))
	if end.Sub(now) < 12*time.Second {
		return nil
	}
	p := &finitePermit{scope: who, from: first, coreAt: core.ObservedAt, graphAt: graph.ObservedAt, until: end, core: coreRoom, graph: graphRoom, reserve: c.reserve.reserve, extra: c.reserve.orgConcurrentSiblings, allowed: allowed}
	if !o.room(p, "core", 32, now) || !o.room(p, "graphql", 32, now) {
		o.decisionLocked("observed_spend_or_pending")
		return nil
	}
	o.decisionLocked("admitted_observed_windows")
	o.rememberFiniteRoom(p)
	return p
}

type finiteSharedGraphProbeKey struct{}
