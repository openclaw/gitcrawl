package github

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type orgHistoryActivityKey struct{}
type orgActiveHistoryKey struct{}
type OrgHistoryActivity struct {
	peerWire, peerContent map[int64]int
	sql                   map[string]int

	holder                                string
	primaryHTTP                           int
	phase, stop                           string
	dbBusy                                bool
	mu                                    sync.Mutex
	start, last                           time.Time
	active, provider, content, apply, ack int
	ready, eligible, funded, other        bool
	reason                                string
	sampled                               bool
	values                                map[string]time.Duration
	counts                                map[string]int64
}

func NewOrgHistoryActivity() *OrgHistoryActivity {
	now := time.Now()
	return &OrgHistoryActivity{peerWire: map[int64]int{}, peerContent: map[int64]int{}, sql: map[string]int{}, start: now, last: now, values: map[string]time.Duration{}, counts: map[string]int64{}}
}
func WithOrgHistoryActivity(ctx context.Context, a *OrgHistoryActivity) context.Context {
	if a == nil {
		return ctx
	}
	return context.WithValue(ctx, orgHistoryActivityKey{}, a)
}
func (a *OrgHistoryActivity) advance(now time.Time) {
	d := now.Sub(a.last)
	a.last = now
	a.values["wall"] += d
	if a.primaryHTTP > 0 {
		a.values["primary_provider"] += d
	}
	if a.phase != "" {
		a.values["source_phase_"+a.phase] += d
	}

	if a.provider >= 2 {
		a.values["multiple_provider_waits"] += d
	}
	if len(a.peerWire) >= 2 {
		a.values["cross_repository_provider_overlap"] += d
	}
	if len(a.peerContent) >= 2 {
		a.values["cross_repository_content_overlap"] += d
	}
	for stage, n := range a.sql {
		if n > 0 {
			a.values[stage] += d
		}
	}
	if a.provider > 0 {
		a.values["provider"] += d
	}
	if a.content > 0 {
		a.values["content_provider"] += d
	}
	if a.provider > 0 && a.content == 0 {
		a.values["only_quota_or_metadata_provider"] += d
	}
	if a.apply > 0 {
		a.values["native_application"] += d
	}
	if a.ack > 0 {
		a.values["native_acknowledgement"] += d
	}
	writing := a.apply > 0 || a.ack > 0
	if writing {
		a.values["native_apply_or_ack"] += d
	}
	if writing && a.provider > 0 {
		a.values["provider_and_native_write"] += d
	}
	if a.active > 0 {
		a.values["native_history_turn"] += d
	}
	if !a.sampled {
		a.values["backlog_unobserved"] += d
		return
	}
	if !a.ready {
		return
	}
	a.values["pending_parent_sampled"] += d
	if a.provider > 0 {
		return
	}
	a.values["pending_no_provider"] += d
	if !a.eligible {
		a.values["pending_no_provider_"+a.reason] += d
		if a.reason == "outside_primary_safe_window" && a.phase != "" {
			a.values["closed_with_pending_"+a.phase] += d
			if a.primaryHTTP > 0 {
				a.values["closed_with_pending_and_primary_http"] += d
			}
		}

		return
	}
	a.values["externally_clear_pending_no_provider"] += d
	if writing {
		a.values["externally_clear_pending_write_only"] += d
		return
	}
	a.values["externally_clear_pending_no_provider_or_write"] += d
	switch {
	case a.active > 0:
		a.values["externally_clear_idle_history_turn_local_work"] += d
		a.values["admitted_turn_pending_without_wire_or_apply"] += d
	case a.other:
		a.values["externally_clear_idle_another_expansion_owner"] += d
		if a.holder != "" {
			a.values["other_owner_"+a.holder] += d
		}
	default:
		a.values["externally_clear_idle_source_slot_free"] += d
		if a.dbBusy {
			a.values["externally_clear_idle_slot_free_source_connection_in_use"] += d
		}
		if a.phase != "" {
			a.values["externally_clear_idle_phase_"+a.phase] += d
		}
		if a.phase == "awaiting_poll" && a.stop != "" {
			a.values["externally_clear_idle_after_"+a.stop] += d
		}

		if a.funded {
			a.values["externally_clear_idle_slot_free_verified_headroom"] += d
		}
	}
}
func (a *OrgHistoryActivity) wire(kind string, repo int64, n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now())
	if kind == "primary_provider" {
		a.primaryHTTP += n
		return
	}
	a.provider += n
	if repo > 0 {
		a.peerWire[repo] += n
		if a.peerWire[repo] == 0 {
			delete(a.peerWire, repo)
		}
	}
	if kind == "content" {
		a.content += n
		if repo > 0 {
			a.peerContent[repo] += n
			if a.peerContent[repo] == 0 {
				delete(a.peerContent, repo)
			}
		}
	}
}
func OrgHistorySQLClock(ctx context.Context) func(string, int) {
	a, _ := ctx.Value(orgActiveHistoryKey{}).(*OrgHistoryActivity)
	if a == nil {
		return nil
	}
	return a.stage
}
func (a *OrgHistoryActivity) stage(stage string, n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now())
	a.sql[stage] += n
	if n > 0 {
		a.counts[stage+"_calls"]++
	}
}
func BeginOrgPrimaryStage(ctx context.Context, key string) func() {
	a, _ := ctx.Value(primaryHTTPActivityKey{}).(*OrgHistoryActivity)
	if a == nil {
		return func() {}
	}
	a.stage(key, 1)
	return func() { a.stage(key, -1) }
}
func (a *OrgHistoryActivity) change(kind string, n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now())
	switch kind {
	case "turn":
		a.active += n
	case "provider":
		a.provider += n
	case "content":
		a.provider += n
		a.content += n
	case "apply":
		a.apply += n
	case "ack":
		a.ack += n
	}
}
func BeginOrgHistoryTurn(ctx context.Context) (context.Context, func()) {
	a, _ := ctx.Value(orgHistoryActivityKey{}).(*OrgHistoryActivity)
	if a == nil {
		return ctx, func() {}
	}
	a.change("turn", 1)
	return context.WithValue(ctx, orgActiveHistoryKey{}, a), func() { a.change("turn", -1) }
}
func OrgHistoryLocalWork(ctx context.Context, ack bool) func() {
	a, _ := ctx.Value(orgActiveHistoryKey{}).(*OrgHistoryActivity)
	if a == nil {
		return func() {}
	}
	k := "apply"
	if ack {
		k = "ack"
	}
	a.change(k, 1)
	return func() { a.change(k, -1) }
}
func OrgHistoryCount(ctx context.Context, key string, n int) {
	a, _ := ctx.Value(orgActiveHistoryKey{}).(*OrgHistoryActivity)
	if a == nil || n == 0 {
		return
	}
	a.mu.Lock()
	a.counts[key] += int64(n)
	a.mu.Unlock()
}
func (a *OrgHistoryActivity) Phase(phase, stop string) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now())
	a.phase = phase
	if stop != "" {
		a.stop = stop
	} else if phase == "primary" {
		a.stop = ""
	}
}
func (a *OrgHistoryActivity) Sample(ready, eligible, funded, other, dbBusy bool, reason string, holder ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now())
	a.holder = ""
	if len(holder) == 1 {
		a.holder = holder[0]
	}
	a.sampled = true
	a.ready = ready
	a.eligible = eligible
	a.funded = funded
	a.other = other
	a.dbBusy = dbBusy
	a.reason = reason
	a.counts["readiness_samples"]++
}
func (a *OrgHistoryActivity) Unknown() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now())
	a.sampled = false
	a.counts["unavailable_samples"]++
}
func (a *OrgHistoryActivity) Report() map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	a.advance(now)
	ms := map[string]int64{}
	for k, v := range a.values {
		ms[k] = v.Milliseconds()
	}
	out := map[string]any{"event": "native_history_elapsed", "from": a.start.UTC().Format(time.RFC3339Nano), "to": now.UTC().Format(time.RFC3339Nano), "milliseconds": ms, "counts": a.counts}
	a.start = now
	a.values = map[string]time.Duration{}
	a.counts = map[string]int64{}
	return out
}

type historyBodyTiming struct {
	repo int64
	io.ReadCloser
	a    *OrgHistoryActivity
	kind string
}

func (r historyBodyTiming) Read(b []byte) (int, error) {
	r.a.wire(r.kind, r.repo, 1)
	defer r.a.wire(r.kind, r.repo, -1)
	return r.ReadCloser.Read(b)
}
func (c *Client) doTimedOrgHistory(req *http.Request) (*http.Response, error) {

	send := func() (*http.Response, error) {
		return observeFiniteWire(req).do(func() (*http.Response, error) { return c.guardedHTTPClient().Do(req) })
	}
	a, _ := req.Context().Value(orgActiveHistoryKey{}).(*OrgHistoryActivity)
	if a == nil {
		m, _ := req.Context().Value(primaryHTTPActivityKey{}).(*OrgHistoryActivity)
		if m == nil {
			return send()
		}
		m.wire("primary_provider", 0, 1)
		resp, e := send()
		m.wire("primary_provider", 0, -1)
		m.mu.Lock()
		m.counts["primary_requests"]++
		m.mu.Unlock()
		if resp != nil && resp.Body != nil {
			resp.Body = historyBodyTiming{ReadCloser: resp.Body, a: m, kind: "primary_provider"}
		}
		return resp, e
	}
	probe, _ := req.Context().Value(graphQLQuotaProbeKey{}).(bool)
	quota, _ := req.Context().Value(orgQuotaOnlyKey{}).(bool)
	kind := "provider"
	if req.URL.Path == "/graphql" && !probe && !quota || strings.Contains(req.URL.Path, "/issues/") || issueListWire(req) != nil {
		kind = "content"
	}
	boundRepo, _ := orgRepository(req.Context())
	a.wire(kind, boundRepo.ID, 1)
	resp, e := send()
	a.wire(kind, boundRepo.ID, -1)
	a.mu.Lock()
	a.counts["provider_requests"]++
	if kind == "content" {
		a.counts["content_requests"]++
	}
	a.mu.Unlock()
	if resp != nil && resp.Body != nil {
		resp.Body = historyBodyTiming{ReadCloser: resp.Body, a: a, kind: kind, repo: boundRepo.ID}
	}
	return resp, e
}

type primaryHTTPActivityKey struct{}

func WithPrimaryHTTPActivity(ctx context.Context, a *OrgHistoryActivity) context.Context {
	if a == nil {
		return ctx
	}
	return context.WithValue(ctx, primaryHTTPActivityKey{}, a)
}
