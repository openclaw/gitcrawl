package github

import (
	"crypto/sha256"
	"net/http"
	"strings"
	"time"
)

func (o *OrgFiniteProvider) decision(k string) { o.mu.Lock(); defer o.mu.Unlock(); o.decisionLocked(k) }
func (o *OrgFiniteProvider) decisionLocked(k string) {
	if o.decisions == nil {
		o.decisions = map[string]int64{}
	}
	o.decisions[k]++
}
func (o *OrgFiniteProvider) rememberVerified(scope [32]byte, resource string, v OrgQuotaWindow) bool {
	if o.verified == nil {
		o.verified = map[finiteBalanceKey]OrgQuotaWindow{}
	}
	key := finiteBalanceKey{scope, resource}
	if old := o.verified[key]; old.ObservedAt.After(v.ObservedAt) {
		return false
	}
	o.verified[key] = v
	// A genuine lower account observation remains binding even when it
	// cannot fund a replacement permit, including free REST quota probes.
	o.observeLower(scope, RateLimitSnapshot{Resource: resource, Limit: v.Limit, Remaining: v.Remaining, ResetAt: v.ResetAt}, time.Now())
	return true
}
func (o *OrgFiniteProvider) seal(resp *http.Response, scope [32]byte, q RateLimitSnapshot) bool {
	now := time.Now()
	if resp == nil || resp.Request == nil || resp.StatusCode != http.StatusOK || q.Limit <= 0 || q.Remaining < 0 || q.Remaining > q.Limit || !q.ResetAt.After(now) {
		return false
	}
	observation := catalogResponseObservation(OrgCatalogObservation{}, resp)
	a := &orgQuotaAttempt{scope: scope, balances: &o.receiptBook}
	if q.Resource == "core" && (observation.Resource != "core" || observation.Limit == nil || observation.Remaining == nil || *observation.Limit != q.Limit || *observation.Remaining != q.Remaining || !observation.ResetAt.Equal(q.ResetAt)) {
		return false
	}
	stamp := a.receiptTime(resp, observation)
	if !orgFresh(stamp, time.Now()) {
		return false
	}
	w := OrgQuotaWindow{q.Limit, q.Remaining, q.ResetAt, stamp}
	stored := o.rememberVerified(scope, q.Resource, w)
	if capture, _ := resp.Request.Context().Value(finiteSharedGraphProbeKey{}).(*orgPinnedProbe); capture != nil && q.Resource == "graphql" {
		*capture = orgPinnedProbe{scope: scope, window: w}
	}
	if !stored || q.Resource != "graphql" {
		return false
	}
	spend, _ := resp.Request.Context().Value(finiteSpendKey{}).(*finiteSpend)
	if spend == nil || spend.scope != scope || spend.resource != "graphql" || !graphPriceReceiptMatches(resp, q, spend, observation) {
		return false
	}
	return true
}

// Ordinary conservative observations may lack a provider Date or request ID.
// Releasing an estimate requires both, matching header and body accounting,
// and the actual authenticated request carrying this unique debit.
func graphPriceReceiptMatches(resp *http.Response, q RateLimitSnapshot, spend *finiteSpend, h OrgCatalogObservation) bool {
	req := resp.Request
	if req.URL == nil || req.Method != http.MethodPost || req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.URL.User != nil || req.URL.Path != "/graphql" || req.URL.RawQuery != "" {
		return false
	}
	auth := req.Header.Values("Authorization")
	if len(auth) != 1 {
		return false
	}
	token, ok := strings.CutPrefix(auth[0], "Bearer ")
	if !ok || token == "" || sha256.Sum256([]byte(token)) != spend.scope {
		return false
	}
	fields := resp.Header.Values("X-RateLimit-Resource")
	return len(fields) == 1 && strings.TrimSpace(fields[0]) == "graphql" && h.RequestID != "" && !h.Date.IsZero() && !h.Date.Before(spend.at.UTC().Truncate(time.Second)) && h.Limit != nil && *h.Limit == q.Limit && h.Remaining != nil && *h.Remaining == q.Remaining && h.ResetAt.Equal(q.ResetAt)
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
