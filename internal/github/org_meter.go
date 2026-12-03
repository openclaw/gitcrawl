package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"
)

// OrgQuotaWindow contains raw provider evidence, never a local reservation or credential.
type OrgQuotaWindow struct {
	Limit      int       `json:"limit"`
	Remaining  int       `json:"remaining"`
	ResetAt    time.Time `json:"reset_at"`
	ObservedAt time.Time `json:"observed_at"`
}

// OrgQuotaUsage separates owned dispatch receipts from a change in a shared
// balance. MeasuredPoints is only a subtotal while UnmeasuredRequests > 0.
type OrgQuotaUsage struct {
	Attempts                  int             `json:"attempts"`
	EstimatedPoints           int             `json:"estimated_points"` // all dispatch estimates, including subsequently measured requests
	MeasuredRequests          int             `json:"measured_requests"`
	MeasuredPoints            int             `json:"measured_points"`
	UnmeasuredRequests        int             `json:"unmeasured_requests"`
	UnmeasuredEstimatedPoints int             `json:"unmeasured_estimated_points"`
	GraphQL                   *OrgQuotaWindow `json:"graphql,omitempty"`
	SharedWindowDelta         *int            `json:"shared_window_delta,omitempty"`
}

type OrgQuotaMeter struct {
	replay       orgQuotaReplay
	mu           sync.Mutex
	usage        OrgQuotaUsage
	first        OrgQuotaWindow
	scope        [32]byte
	incomparable bool
	latest       int
}
type orgMeterKey struct{}

// WithOrgQuotaMeter scopes GraphQL billing evidence to work descended from ctx.
func WithOrgQuotaMeter(ctx context.Context) (context.Context, *OrgQuotaMeter) {
	m := new(OrgQuotaMeter)
	return context.WithValue(ctx, orgMeterKey{}, m), m
}

// Snapshot copies the receipt without consulting the transport or credentials.
func (m *OrgQuotaMeter) Snapshot() OrgQuotaUsage {
	m.mu.Lock()
	defer m.mu.Unlock()
	u := m.usage
	if u.GraphQL != nil {
		v := *u.GraphQL
		u.GraphQL = &v
	}
	if u.SharedWindowDelta != nil {
		v := *u.SharedWindowDelta
		u.SharedWindowDelta = &v
	}
	return u
}

type orgObservedBalance struct {
	replay        orgQuotaReplay
	mu            sync.Mutex
	scope         [32]byte
	graphql, core *orgQuotaAttempt
}
type orgQuotaAttempt struct {
	balances           *orgObservedBalance
	meter              *OrgQuotaMeter
	estimate, sequence int
	scope              [32]byte
	window             OrgQuotaWindow // guarded by balances.mu, for advisory headroom only
}
type orgAttemptKey struct{}

const orgQuotaFreshness = 2 * time.Minute
const orgQuotaDateSkew = 5 * time.Second
const orgQuotaReplayCapacity = 4096

type orgQuotaReceiptID struct {
	scope [32]byte
	id    string
}

type orgQuotaReplay struct {
	mu            sync.Mutex
	seen          map[orgQuotaReceiptID]time.Time
	overflowUntil time.Time
}

// Never evict live identities to make space. If an identity cannot be stored,
// refuse unknown identities until all untracked observations have aged out.
func (r *orgQuotaReplay) accept(key orgQuotaReceiptID, clock func() time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := clock()
	// A Date up to the permitted clock skew in the future stays admissible
	// slightly longer than a full freshness interval from receipt.
	until := now.Add(orgQuotaFreshness + orgQuotaDateSkew)
	if expiry, ok := r.seen[key]; ok && !now.After(expiry) {
		r.seen[key] = until
		return false
	}
	if !now.After(r.overflowUntil) {
		r.overflowUntil = until
		return false
	}
	if len(r.seen) >= orgQuotaReplayCapacity {
		for k, expiry := range r.seen {
			if now.After(expiry) {
				delete(r.seen, k)
			}
		}
		if len(r.seen) >= orgQuotaReplayCapacity {
			r.overflowUntil = until
			return false
		}
	}
	if r.seen == nil {
		r.seen = make(map[orgQuotaReceiptID]time.Time)
	}
	r.seen[key] = until
	return true
}

func (a *orgQuotaAttempt) receiptTime(resp *http.Response, o OrgCatalogObservation) time.Time {
	at := orgQuotaTime(resp, o)
	if at.IsZero() || len(resp.Header.Values("X-GitHub-Request-Id")) == 0 {
		return at
	}
	if o.RequestID == "" {
		return time.Time{}
	}
	// The expansion client outlives individual cycle meters. Standalone metered
	// clients have no shared headroom but must still deduplicate their own work.
	var replay *orgQuotaReplay
	if a.balances != nil {
		replay = &a.balances.replay
	} else {
		replay = &a.meter.replay
	}
	if !replay.accept(orgQuotaReceiptID{a.scope, strings.ToUpper(o.RequestID)}, time.Now) {
		return time.Time{}
	}
	return at
}

// Register after all admission and credential checks. Unanswered attempts keep
// their estimate; each retry and nested preflight gets an independent receipt.
func (c *Client) orgQuotaDispatch(req *http.Request, token, resource string, cost int) (*http.Request, *orgQuotaAttempt) {
	m, _ := req.Context().Value(orgMeterKey{}).(*OrgQuotaMeter)
	if resource != "graphql" {
		m = nil
	}
	if c.orgBalance == nil && m == nil {
		return req, nil
	}
	estimate, _ := req.Context().Value(graphQLRequestEstimateKey{}).(int)
	a := &orgQuotaAttempt{balances: c.orgBalance, meter: m, scope: sha256.Sum256([]byte(token)), estimate: max(estimate, cost)}
	if m != nil {
		m.mu.Lock()
		m.usage.Attempts++
		m.usage.EstimatedPoints += a.estimate
		if m.usage.Attempts == 1 {
			m.scope = a.scope
		} else if a.scope != m.scope {
			m.incomparable = true
			m.usage.SharedWindowDelta = nil
		}
		a.sequence = m.usage.Attempts
		m.usage.UnmeasuredRequests++
		m.usage.UnmeasuredEstimatedPoints += a.estimate
		m.mu.Unlock()
	}
	if b := a.balances; b != nil {
		b.mu.Lock()
		if b.scope != a.scope {
			b.scope = a.scope
			b.core = nil
			b.graphql = nil
		}
		if resource == "graphql" {
			b.graphql = a
		} else {
			b.core = a
		}
		b.mu.Unlock()
	}
	return req.WithContext(context.WithValue(req.Context(), orgAttemptKey{}, a)), a
}

// A core GET has a shared balance but no authoritative per-request GraphQL cost.
func (a *orgQuotaAttempt) coreResponse(resp *http.Response) {
	if a == nil || a.balances == nil || resp.StatusCode != http.StatusOK {
		return
	}
	o := catalogResponseObservation(OrgCatalogObservation{}, resp)
	at := a.receiptTime(resp, o)
	if o.Resource != "core" || o.Limit == nil || o.Remaining == nil || at.IsZero() {
		return
	}
	a.observeWindow(OrgQuotaWindow{*o.Limit, *o.Remaining, o.ResetAt, at})
}
func (a *orgQuotaAttempt) observeWindow(w OrgQuotaWindow) bool {
	if w.Limit <= 0 || w.Remaining < 0 || w.Remaining > w.Limit || !w.ResetAt.After(w.ObservedAt) {
		return false
	}
	if b := a.balances; b != nil {
		b.mu.Lock()
		a.window = w
		b.mu.Unlock()
	}
	return true
}

// Do not treat explicit cache hits, stale/dubious dates or conflicting date
// headers as evidence of this dispatch. Absence of optional cache/Date headers
// is allowed: age is then measured from the direct response receipt.
func orgQuotaTime(resp *http.Response, o OrgCatalogObservation) time.Time {
	now := time.Now().UTC()
	if o.SuspectCache {
		return time.Time{}
	}
	if len(resp.Header.Values("Date")) == 0 {
		return now
	}
	age := now.Sub(o.Date)
	if o.Date.IsZero() || age < -orgQuotaDateSkew || age > orgQuotaFreshness {
		return time.Time{}
	}
	if o.Date.Before(now) {
		return o.Date.UTC()
	}
	return now
}

type skipOrgQuotaField struct{}

func (*skipOrgQuotaField) UnmarshalJSON([]byte) error { return nil }

// Match exact GraphQL field names (not encoding/json's case-folded struct
// aliases). Skip unrelated data without copying large history connections.
func orgQuotaFields(data json.RawMessage) map[string]json.RawMessage {
	d := json.NewDecoder(bytes.NewReader(data))
	if tok, e := d.Token(); e != nil || tok != json.Delim('{') {
		return nil
	}
	var raw json.RawMessage
	var skip skipOrgQuotaField
	for d.More() {
		key, e := d.Token()
		if e != nil {
			return nil
		}
		if key == "rateLimit" {
			if raw != nil || d.Decode(&raw) != nil {
				return nil
			}
		} else if d.Decode(&skip) != nil {
			return nil
		}
	}
	fields, e := orgObject(raw)
	if e != nil {
		return nil
	}
	return fields
}

func orgQuotaResponse(resp *http.Response, data json.RawMessage) {
	a, _ := resp.Request.Context().Value(orgAttemptKey{}).(*orgQuotaAttempt)
	if a == nil {
		return
	}
	observedAt := a.receiptTime(resp, catalogResponseObservation(OrgCatalogObservation{}, resp))
	if observedAt.IsZero() {
		return
	}
	fields := orgQuotaFields(data)
	number := func(key string) (n int, ok bool) {
		raw := fields[key]
		if len(raw) == 0 || raw[0] < '0' || raw[0] > '9' || json.Unmarshal(raw, &n) != nil {
			return
		}
		return n, true
	}
	cost, measured := number("cost")
	remaining, remOK := number("remaining")
	lim, limOK := number("limit")
	var reset time.Time
	var w *OrgQuotaWindow
	if remOK && limOK && json.Unmarshal(fields["resetAt"], &reset) == nil {
		v := OrgQuotaWindow{lim, remaining, reset.UTC(), observedAt}
		if a.observeWindow(v) {
			w = &v
		}
	}

	if m := a.meter; m != nil {
		m.mu.Lock()
		defer m.mu.Unlock()
		if measured && (!limOK || cost <= lim) && cost <= math.MaxInt-m.usage.MeasuredPoints {
			m.usage.MeasuredRequests++
			m.usage.MeasuredPoints += cost
			m.usage.UnmeasuredRequests--
			m.usage.UnmeasuredEstimatedPoints -= a.estimate
		}
		if w == nil {
			return
		}
		if m.usage.GraphQL == nil {
			m.first = *w
		} else if a.sequence <= m.latest || m.scope != a.scope || m.first.Limit != w.Limit || !m.first.ResetAt.Equal(w.ResetAt) || w.Remaining > m.usage.GraphQL.Remaining {
			m.incomparable = true
			m.usage.SharedWindowDelta = nil
		} else if !m.incomparable {
			d := m.first.Remaining - w.Remaining
			m.usage.SharedWindowDelta = &d
		}
		if a.sequence > m.latest {
			m.latest = a.sequence
			m.usage.GraphQL = w
		}
	}
}

// OrgExpansionHeadroom is advisory scheduling evidence, never admission. It
// cannot refresh credentials, issue requests or spend an extra quota probe.
func (c *Client) OrgExpansionHeadroom(now time.Time) (core, graphql int, ok bool) {
	b := c.orgBalance
	if b == nil || !c.orgExpansion {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.core == nil || b.graphql == nil {
		return
	}
	spend := func(w OrgQuotaWindow) (int, bool) {
		if w.ObservedAt.IsZero() || now.Before(w.ObservedAt) || now.Sub(w.ObservedAt) > orgQuotaFreshness || !w.ResetAt.After(now) {
			return 0, false
		}
		floor, err := c.reserve.floor(RateLimitSnapshot{Limit: w.Limit, Remaining: w.Remaining, ResetAt: w.ResetAt})
		return max(0, w.Remaining-floor), err == nil
	}
	core, cok := spend(b.core.window)
	g := b.graphql.window
	// Do not refund a larger dispatch estimate merely because a provider reply
	// reports a higher raw balance. Admission uses the same rolling low-water mark.
	c.reserve.mu.Lock()
	q := c.reserve.graphqlObserved
	c.reserve.mu.Unlock()
	if q.Resource != "graphql" || !q.ResetAt.Equal(g.ResetAt) {
		return 0, 0, false
	}
	g.Remaining = min(g.Remaining, q.Remaining)
	graphql, gok := spend(g)
	if !cok || !gok {
		return 0, 0, false
	}
	return core, graphql, true
}
