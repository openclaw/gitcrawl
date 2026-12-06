package github

import (
	"net/http"
	"strings"
	"time"
)

type finiteWires struct {
	last                                     time.Time
	low, primary, lowContent, primaryContent int
	requests, foregroundYields               int64
	overlap, contentOverlap                  time.Duration
}

func (m *finiteWires) advance(now time.Time) {
	if !m.last.IsZero() {
		d := now.Sub(m.last)
		if m.low > 0 && m.primary > 0 {
			m.overlap += d
		}
		if m.lowContent > 0 && m.primaryContent > 0 {
			m.contentOverlap += d
		}
	}
	m.last = now
}
func finiteWire(req *http.Request) func() {
	ctx := req.Context()
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	if o == nil || o.retired.Load() {
		return func() {}
	}
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	primary, _ := ctx.Value(primaryHTTPActivityKey{}).(*OrgHistoryActivity)
	if p == nil && primary == nil {
		return func() {}
	}
	probe, _ := ctx.Value(graphQLQuotaProbeKey{}).(bool)
	quota, _ := ctx.Value(orgQuotaOnlyKey{}).(bool)
	content := req.URL.Path == "/graphql" && !probe && !quota || strings.Contains(req.URL.Path, "/issues/")
	mark := func(change int) {
		o.mu.Lock()
		defer o.mu.Unlock()
		m := &o.metrics
		m.advance(time.Now())
		if p != nil {
			m.low += change
			if change > 0 {
				m.requests++
			}
			if content {
				m.lowContent += change
			}
		} else {
			m.primary += change
			if content {
				m.primaryContent += change
			}
		}
	}
	mark(1)
	return func() { mark(-1) }
}
func (o *OrgFiniteProvider) Metrics() map[string]int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.metrics.advance(time.Now())
	out := map[string]int64{"finite_requests": o.metrics.requests, "primary_http_overlap_ms": o.metrics.overlap.Milliseconds(), "primary_content_http_overlap_ms": o.metrics.contentOverlap.Milliseconds(), "foreground_preemptions": o.metrics.foregroundYields}
	for k, v := range o.decisions {
		out[k] = v
	}
	return out
}
