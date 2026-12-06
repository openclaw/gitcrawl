package github

import (
	"net/http"
	"strings"
	"sync"
	"time"
)

type OrgHistoryPairMetrics struct {
	Requests         [2]int    `json:"http_requests"`
	ContentRequests  [2]int    `json:"content_requests"`
	OverlapMS        int64     `json:"http_overlap_ms"`
	ContentOverlapMS int64     `json:"content_overlap_ms"`
	CoreHeadroom     int       `json:"core_headroom"`
	GraphQLHeadroom  int       `json:"graphql_headroom"`
	ProofValidUntil  time.Time `json:"observed_quota_valid_until"`
}
type orgHistoryPairWire struct {
	mu                      sync.Mutex
	last                    time.Time
	active, content         [2]int
	overlap, contentOverlap time.Duration
	m                       OrgHistoryPairMetrics
}
type orgHistoryPairTransport struct {
	base http.RoundTripper
	wire *orgHistoryPairWire
	repo int
}

func (w *orgHistoryPairWire) set(repo int, content bool, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	dt := now.Sub(w.last)
	if w.active[0] > 0 && w.active[1] > 0 {
		w.overlap += dt
	}
	if w.content[0] > 0 && w.content[1] > 0 {
		w.contentOverlap += dt
	}
	w.last = now
	w.active[repo] += n
	if content {
		w.content[repo] += n
	}
	if n > 0 {
		w.m.Requests[repo]++
		if content {
			w.m.ContentRequests[repo]++
		}
	}
}
func (w *orgHistoryPairWire) result() OrgHistoryPairMetrics {
	w.mu.Lock()
	defer w.mu.Unlock()
	r := w.m
	r.OverlapMS = w.overlap.Milliseconds()
	r.ContentOverlapMS = w.contentOverlap.Milliseconds()
	return r
}
func (t orgHistoryPairTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if p := issueListWire(r); p != nil {
		p.dispatched.Add(1)
	}
	probe, _ := r.Context().Value(graphQLQuotaProbeKey{}).(bool)
	quotaOnly, _ := r.Context().Value(orgQuotaOnlyKey{}).(bool)
	content := (r.URL.Path == "/graphql" && !probe && !quotaOnly) || strings.Contains(r.URL.Path, "/issues/") || issueListWire(r) != nil
	t.wire.set(t.repo, content, 1)
	defer t.wire.set(t.repo, content, -1)
	return t.base.RoundTrip(r)
}
