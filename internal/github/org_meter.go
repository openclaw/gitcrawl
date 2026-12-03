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
	SharedWindowSpanMS        *int64          `json:"shared_window_span_ms,omitempty"`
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
		if ms := u.GraphQL.ObservedAt.Sub(m.first.ObservedAt).Milliseconds(); ms > 0 {
			u.SharedWindowSpanMS = &ms
		}
	}
	return u
}

type orgObservedBalance struct {
	replay                          orgQuotaReplay
	mu                              sync.Mutex
	scope                           [32]byte
	graphql, core                   *orgQuotaAttempt
	coreDiscarded, graphqlDiscarded bool // a prior attempt was cleared on this scope transition
}

// Private to one synchronous quota refresh. Retries clear the capture at dispatch;
// only the exact accepted response can supply its provider observation time.
type orgPinnedProbe struct {
	scope  [32]byte
	window OrgQuotaWindow
}
type orgProbeCaptureKey struct{}
type orgDispatchBudget struct {
	probe    orgPinnedProbe
	budget   RateLimitSnapshot
	budgetAt time.Time
}
type orgQuotaAttempt struct {
	balances           *orgObservedBalance
	meter              *OrgQuotaMeter
	estimate, sequence int
	scope              [32]byte
	state, lane        string // state guarded by balances.mu; lane is fixed at dispatch
	orgDispatchBudget
	completed bool           // guarded by balances.mu; distinct from observing billing on a rejected envelope
	window    OrgQuotaWindow // guarded by balances.mu, for advisory headroom only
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
func (r *orgQuotaReplay) rejection(key orgQuotaReceiptID, clock func() time.Time) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := clock()
	// A Date up to the permitted clock skew in the future stays admissible
	// slightly longer than a full freshness interval from receipt.
	until := now.Add(orgQuotaFreshness + orgQuotaDateSkew)
	if expiry, ok := r.seen[key]; ok && !now.After(expiry) {
		r.seen[key] = until
		return "replay"
	}
	if !now.After(r.overflowUntil) {
		r.overflowUntil = until
		return "replay_capacity"
	}
	if len(r.seen) >= orgQuotaReplayCapacity {
		for k, expiry := range r.seen {
			if now.After(expiry) {
				delete(r.seen, k)
			}
		}
		if len(r.seen) >= orgQuotaReplayCapacity {
			r.overflowUntil = until
			return "replay_capacity"
		}
	}
	if r.seen == nil {
		r.seen = make(map[orgQuotaReceiptID]time.Time)
	}
	r.seen[key] = until
	return ""
}

func (a *orgQuotaAttempt) receiptTime(resp *http.Response, o OrgCatalogObservation) time.Time {
	at := orgQuotaTime(resp, o)
	if at.IsZero() {
		switch {
		case o.SuspectCache:
			a.mark("suspect_cache")
		case o.Date.IsZero():
			a.mark("invalid_date")
		default:
			a.mark("date_out_of_range")
		}
		return at
	}
	if len(resp.Header.Values("X-GitHub-Request-Id")) == 0 {
		return at
	}
	if o.RequestID == "" {
		a.mark("invalid_request_id")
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
	if reason := replay.rejection(orgQuotaReceiptID{a.scope, strings.ToUpper(o.RequestID)}, time.Now); reason != "" {
		a.mark(reason)
		return time.Time{}
	}
	return at
}

// Register after all admission and credential checks. Unanswered attempts keep
// their estimate; each retry and nested preflight gets an independent receipt.
func (c *Client) orgQuotaDispatch(req *http.Request, token, resource string, cost int, budget orgDispatchBudget) (*http.Request, *orgQuotaAttempt) {
	m, _ := req.Context().Value(orgMeterKey{}).(*OrgQuotaMeter)
	history := m != nil
	if resource != "graphql" {
		m = nil
	}
	if c.orgBalance == nil && m == nil {
		return req, nil
	}
	estimate, _ := req.Context().Value(graphQLRequestEstimateKey{}).(int)
	a := &orgQuotaAttempt{balances: c.orgBalance, meter: m, orgDispatchBudget: budget, scope: sha256.Sum256([]byte(token)), estimate: max(estimate, cost)}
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
		probe, _ := req.Context().Value(graphQLQuotaProbeKey{}).(bool)
		a.state = "in_flight"
		if resource == "graphql" && probe {
			a.lane = "quota_probe"
			if capture, _ := req.Context().Value(orgProbeCaptureKey{}).(*orgPinnedProbe); capture != nil {
				*capture = orgPinnedProbe{}
			}
		} else if _, actors := req.Context().Value(orgActorsKey{}).(func(string, string) bool); actors {
			a.lane = "actors"
		} else if history {
			a.lane = "metered_history"
		}
		b.mu.Lock()
		if b.scope != a.scope {
			b.coreDiscarded, b.graphqlDiscarded = b.core != nil, b.graphql != nil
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

// Track the latest dispatch, not a request history. After headers arrive the
// GraphQL body may still be unread; do not label it in flight or unanswered.
func (a *orgQuotaAttempt) mark(state string) {
	if a != nil && a.balances != nil {
		a.balances.mu.Lock()
		a.state = state
		a.balances.mu.Unlock()
	}
}

// A core GET has a shared balance but no authoritative per-request GraphQL cost.
func (a *orgQuotaAttempt) coreResponse(resp *http.Response) {
	if a == nil || a.balances == nil || resp.StatusCode != http.StatusOK {
		return
	}
	o := catalogResponseObservation(OrgCatalogObservation{}, resp)
	at := a.receiptTime(resp, o)
	if at.IsZero() {
		return
	}
	if o.Resource != "core" || o.Limit == nil || o.Remaining == nil {
		a.mark("missing_or_invalid_window")
		return
	}
	a.observeWindow(OrgQuotaWindow{*o.Limit, *o.Remaining, o.ResetAt, at})
}
func (a *orgQuotaAttempt) observeWindow(w OrgQuotaWindow) bool {
	if w.Limit <= 0 || w.Remaining < 0 || w.Remaining > w.Limit || !w.ResetAt.After(w.ObservedAt) {
		a.mark("invalid_window")
		return false
	}
	if b := a.balances; b != nil {
		b.mu.Lock()
		a.state = "observed"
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

// A successful content decoder, not the arrival of headers or partial billing
// data, completes the dispatch for positive advisory credit.
func orgContentComplete(resp *http.Response) {
	a, _ := resp.Request.Context().Value(orgAttemptKey{}).(*orgQuotaAttempt)
	if a != nil && a.balances != nil && a.lane != "quota_probe" && resp.StatusCode == http.StatusOK {
		a.balances.mu.Lock()
		a.completed = true
		a.balances.mu.Unlock()
	}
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

func orgQuotaResponse(resp *http.Response, data json.RawMessage) bool {
	a, _ := resp.Request.Context().Value(orgAttemptKey{}).(*orgQuotaAttempt)
	if a == nil {
		return false
	}
	observedAt := a.receiptTime(resp, catalogResponseObservation(OrgCatalogObservation{}, resp))
	if observedAt.IsZero() {
		return false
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
	} else {
		a.mark("missing_or_invalid_window")
	}

	accepted := resp.StatusCode == http.StatusOK && w != nil && measured && cost <= lim
	if capture, _ := resp.Request.Context().Value(orgProbeCaptureKey{}).(*orgPinnedProbe); capture != nil && a.lane == "quota_probe" && accepted {
		*capture = orgPinnedProbe{scope: a.scope, window: *w}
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
			return false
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
	return accepted
}
