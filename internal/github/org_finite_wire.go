package github

import (
	"io"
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

type finiteWireObservation struct {
	owner        *OrgFiniteProvider
	low, content bool
}

func observeFiniteWire(req *http.Request) finiteWireObservation {
	ctx := req.Context()
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	primary, _ := ctx.Value(primaryHTTPActivityKey{}).(*OrgHistoryActivity)
	if o == nil || o.retired.Load() || p == nil && primary == nil {
		return finiteWireObservation{}
	}
	probe, _ := ctx.Value(graphQLQuotaProbeKey{}).(bool)
	quota, _ := ctx.Value(orgQuotaOnlyKey{}).(bool)
	content := req.URL.Path == "/graphql" && !probe && !quota || strings.Contains(req.URL.Path, "/issues/") || issueListWire(req) != nil
	return finiteWireObservation{owner: o, low: p != nil, content: content}
}

func (w finiteWireObservation) mark(change int, dispatch bool) {
	if w.owner == nil {
		return
	}
	w.owner.mu.Lock()
	defer w.owner.mu.Unlock()
	m := &w.owner.metrics
	m.advance(time.Now())
	if w.low {
		m.low += change
		if dispatch {
			m.requests++
		}
		if w.content {
			m.lowContent += change
		}
	} else {
		m.primary += change
		if w.content {
			m.primaryContent += change
		}
	}
}

type finiteTimedBody struct {
	io.ReadCloser
	observation finiteWireObservation
}

func (b finiteTimedBody) Read(dst []byte) (int, error) {
	b.observation.mark(1, false)
	defer b.observation.mark(-1, false)
	return b.ReadCloser.Read(dst)
}

// Measure the round trip and actual response-body reads. An open, idle body
// is not active provider work; reading more chunks is not another request.
func (w finiteWireObservation) do(send func() (*http.Response, error)) (*http.Response, error) {
	if w.owner == nil {
		return send()
	}
	w.mark(1, true)
	defer w.mark(-1, false)
	resp, err := send()
	if resp != nil && resp.Body != nil {
		resp.Body = finiteTimedBody{resp.Body, w}
	}
	return resp, err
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
