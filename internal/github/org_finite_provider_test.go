package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiniteProviderPrioritizesForegroundWithoutSerializingIt(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	p := &finitePermit{scope: sha256.Sum256([]byte("fixture")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	low := context.WithValue(ctx, finitePermitKey{}, p)
	slow, release, e := enterFiniteProvider(low, "core")
	if e != nil {
		t.Fatal(e)
	}
	high := WithPrimaryHTTPActivity(ctx, NewOrgHistoryActivity())
	g, fg, e := enterFiniteProvider(high, "graphql")
	if e != nil {
		t.Fatal(e)
	}
	_, fg2, e := enterFiniteProvider(high, "graphql")
	if e != nil {
		t.Fatal("foreground serialized", e)
	}
	fg2()
	lowReq, _ := http.NewRequestWithContext(slow, "GET", "https://api.github.com/repos/a/b/issues/1", nil)
	hiReq, _ := http.NewRequestWithContext(g, "POST", "https://api.github.com/graphql", nil)
	lowWire, highWire := observeFiniteWire(lowReq), observeFiniteWire(hiReq)
	lowWire.mark(1, true)
	highWire.mark(1, true)
	time.Sleep(3 * time.Millisecond)
	highWire.mark(-1, false)
	lowWire.mark(-1, false)
	fg()
	if o.Metrics()["primary_content_http_overlap_ms"] < 1 {
		t.Fatal("no independently admitted content overlap")
	}
	opened := make(chan struct{})
	highRelease := make(chan func(), 1)
	go func() {
		close(opened)
		_, done, e := enterFiniteProvider(high, "core")
		if e == nil {
			highRelease <- done
		}
	}()
	<-opened
	select {
	case <-slow.Done():
	case <-time.After(time.Second):
		t.Fatal("foreground could not preempt background")
	}
	if !errors.Is(context.Cause(slow), ErrFiniteProviderYield) {
		t.Fatal(context.Cause(slow))
	}
	release()
	select {
	case done := <-highRelease:
		done()
	case <-time.After(time.Second):
		t.Fatal("foreground stayed blocked")
	}
}
func TestFiniteProviderChargesSharedScopeAndActualGraphCost(t *testing.T) {
	ctx, _ := WithOrgFiniteProvider(t.Context(), nil)
	p := &finitePermit{scope: sha256.Sum256([]byte("fixture")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 10, graph: 10, allowed: func() bool { return true }}
	old, _ := http.NewRequestWithContext(ctx, "POST", "https://api.github.com/graphql", nil)
	old, e := chargeFiniteProvider(old, "fixture", "graphql", 1)
	if e != nil {
		t.Fatal(e)
	}
	low, _ := http.NewRequestWithContext(context.WithValue(ctx, finitePermitKey{}, p), "POST", "https://api.github.com/graphql", nil)
	if _, e = chargeFiniteProvider(low, "fixture", "graphql", 1); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("unsettled foreground graph admitted")
	}
	settleFiniteGraph(&http.Response{Request: old, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":8,"remaining":19900,"limit":20000}}`))
	if _, e = chargeFiniteProvider(low, "another", "graphql", 1); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("changed credential spent source evidence")
	}
	if _, e = chargeFiniteProvider(low, "fixture", "graphql", 3); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("undercharged observed actual cost")
	}
	if _, e = chargeFiniteProvider(low, "fixture", "graphql", 2); e != nil {
		t.Fatal("remaining genuine capacity lost", e)
	}
}

func TestFiniteRealRESTBodyRetainsAdmissionUntilConsumed(t *testing.T) {
	cctx, o := WithOrgFiniteProvider(t.Context(), nil)
	permit := &finitePermit{scope: sha256.Sum256([]byte("fixture")), until: time.Now().Add(time.Minute), from: time.Now().Add(-time.Second), core: 1000, graph: 1000, allowed: func() bool { return true }}
	low := context.WithValue(cctx, finitePermitKey{}, permit)
	deliver := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			return
		case <-deliver:
		}
		_, _ = io.WriteString(w, "delayed reply")
	}))
	defer server.Close()
	c := New(Options{BaseURL: server.URL, Token: "fixture", HTTPClient: server.Client()})
	resp, e := c.doOnce(low, "GET", "/test", nil, nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	high := make(chan func(), 1)
	go func() {
		_, done, e := enterFiniteProvider(cctx, "core")
		if e == nil {
			high <- done
		}
	}()
	select {
	case done := <-high:
		done()
		close(deliver)
		t.Fatal("foreground passed while the background body was outstanding")
	case <-time.After(30 * time.Millisecond):
	}
	close(deliver)
	b, e := io.ReadAll(resp.Body)
	resp.Body.Close()
	if e != nil || string(b) != "delayed reply" {
		t.Fatal(string(b), e)
	}
	select {
	case done := <-high:
		done()
	case <-time.After(time.Second):
		t.Fatal("completed body did not release admission")
	}
	_ = o
}
func TestFiniteConfirmationYieldDoesNotWithdrawPublicScope(t *testing.T) {
	root, _ := WithOrgFiniteProvider(t.Context(), nil)
	r := OrgRepository{ID: 17, NodeID: "R17", FullName: "example/repo"}
	root = WithOrgID(WithOrgRepository(root, r), 42)
	p := &finitePermit{scope: sha256.Sum256([]byte("ghs_fixture")), until: time.Now().Add(time.Minute), from: time.Now().Add(-time.Second), core: 1000, graph: 1000, allowed: func() bool { return true }}
	low := context.WithValue(root, finitePermitKey{}, p)
	started := make(chan struct{})
	c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/rate_limit" {
			body := fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19000,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
			return &http.Response{StatusCode: 200, Request: req, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
		}
		close(started)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}}).OrgExpansionClient()
	failed := make(chan error, 1)
	go func() { failed <- c.ConfirmOrgRepository(low, r) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no actual metadata request")
	}
	_, done, e := enterFiniteProvider(WithPrimaryHTTPActivity(root, NewOrgHistoryActivity()), "core")
	if e != nil {
		t.Fatal(e)
	}
	done()
	select {
	case e := <-failed:
		if !errors.Is(e, ErrFiniteProviderYield) || IsOrgIdentityError(e) {
			t.Fatal("local preemption became identity denial", e)
		}
	case <-time.After(time.Second):
		t.Fatal("preempted confirmation hung")
	}
}
func TestFiniteLowerProviderBalanceAndSpanningUnknownSpend(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	scope := sha256.Sum256([]byte("fixture"))
	now := time.Now()
	prior, _ := http.NewRequestWithContext(ctx, "POST", "https://api.github.com/graphql", nil)
	prior, e := chargeFiniteProvider(prior, "fixture", "graphql", 1)
	if e != nil {
		t.Fatal(e)
	}
	p := &finitePermit{scope: scope, from: now.Add(time.Nanosecond), until: now.Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	low, _ := http.NewRequestWithContext(context.WithValue(ctx, finitePermitKey{}, p), "POST", "https://api.github.com/graphql", nil)
	if _, e = chargeFiniteProvider(low, "fixture", "graphql", 1); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("unresolved foreground operation spanning observation admitted", e)
	}
	o.mu.Lock()
	o.observeLower(scope, RateLimitSnapshot{Resource: "graphql", Limit: 20000, Remaining: 10001, ResetAt: now.Add(time.Hour)}, now)
	o.observeLower(scope, RateLimitSnapshot{Resource: "graphql", Limit: 20000, Remaining: 19000, ResetAt: now.Add(time.Hour + 5*time.Second)}, now)
	o.mu.Unlock()
	settleFiniteGraph(&http.Response{Request: prior, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":1}}`))
	if _, e = chargeFiniteProvider(low, "fixture", "graphql", 2); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("later higher probe refilled lower sourced window", e)
	}
}

func TestFiniteIndependentPermitRequiresFreshMatchingNonreplayedReceipts(t *testing.T) {
	for _, mode := range []string{"fresh", "cached_core", "cached_graph", "replayed_core", "replayed_graph"} {
		t.Run(mode, func(t *testing.T) {
			ctx, o := WithOrgFiniteProvider(t.Context(), nil)
			reset := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
			n := 0
			c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
				n++
				h := http.Header{}
				h.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				h.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", n))
				body := ""
				switch req.URL.Path {
				case "/rate_limit":
					if mode == "cached_core" {
						h.Set("Age", "20")
					}
					if mode == "replayed_core" {
						h.Set("X-GitHub-Request-Id", "AAAA:B:0:0:CCCC")
					}
					body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":18000,"reset":%d},"graphql":{"limit":20000,"remaining":17900,"reset":%d}}}`, reset.Unix(), reset.Unix())
				case "/graphql":
					if mode == "cached_graph" {
						h.Set("X-Cache", "HIT")
					}
					if mode == "replayed_graph" {
						h.Set("X-GitHub-Request-Id", "AAAA:B:0:0:FFFF")
					}
					body = fmt.Sprintf(`{"data":{"rateLimit":{"cost":1,"limit":20000,"remaining":17900,"resetAt":%q}}}`, reset.Format(time.RFC3339))
				default:
					return nil, fmt.Errorf("unexpected probe: %s", req.URL.Path)
				}
				return &http.Response{Request: req, StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}).OrgExpansionClient()
			_, ok, e := o.FreshPermit(ctx, c, func() bool { return true })
			if e != nil {
				t.Fatal(e)
			}
			want := !strings.HasPrefix(mode, "cached")
			if ok != want {
				t.Fatal("incorrect source proof", mode, ok, want)
			}
			if strings.HasPrefix(mode, "replayed") {
				// Force a separate wire qualification. Reusing the earlier
				// valid observation at its unchanged expiry is tested separately.
				o.mu.Lock()
				o.verified = nil
				o.lastProbe = time.Time{}
				o.mu.Unlock()
				_, ok, e = o.FreshPermit(ctx, c, func() bool { return true })
				if e != nil || ok {
					t.Fatal("replayed same-source quota accepted", e, ok)
				}
			}
		})
	}
}
func TestFiniteSharedReceiptsAcceptMissingDateButRefuseConflictingRESTHeaders(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	scope := sha256.Sum256([]byte("fixture"))
	c := New(Options{TokenProvider: func(context.Context) (string, error) { return "fixture", nil }}).OrgExpansionClient()
	now := time.Now()
	reset := now.Truncate(time.Second).Add(time.Hour)
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://api.github.com/graphql", nil)
	captured, e := chargeFiniteProvider(req, "fixture", "graphql", 1)
	if e != nil {
		t.Fatal(e)
	}
	payload := json.RawMessage(fmt.Sprintf(`{"rateLimit":{"cost":1,"limit":20000,"remaining":18500,"resetAt":%q}}`, reset.Format(time.RFC3339)))
	orgQuotaResponse(&http.Response{Request: captured, StatusCode: 200, Header: http.Header{}}, payload)
	raw, _ := http.NewRequestWithContext(ctx, "GET", "https://api.github.com/repos/example/peer", nil)
	core, e := chargeFiniteProvider(raw, "fixture", "core", 1)
	if e != nil {
		t.Fatal(e)
	}
	h := http.Header{}
	h.Set("X-RateLimit-Resource", "core")
	h.Set("X-RateLimit-Remaining", "18000")
	h.Set("X-RateLimit-Limit", "20000")
	h.Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
	h.Add("X-RateLimit-Remaining", "5000")
	resp := &http.Response{Request: core, StatusCode: 200, Header: h}
	observeFiniteREST(resp, "core")
	finishFiniteResponse(core)
	if o.verifiedPermit(c, scope, func() bool { return true }, time.Now()) != nil {
		t.Fatal("conflicting REST headers funded work")
	}
	h.Set("X-RateLimit-Remaining", "18000")
	observeFiniteREST(resp, "core")
	p := o.verifiedPermit(c, scope, func() bool { return true }, time.Now())
	if p == nil {
		t.Fatal("direct validated receipts failed to fund source", o.verified, o.charges)
	}
	again := o.verifiedPermit(c, scope, func() bool { return true }, time.Now())
	if again == nil || !again.until.Equal(p.until) {
		t.Fatal("reuse extended proof")
	}
}
func TestFiniteActorResponseFullySettlesSharedGraph(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	c := New(Options{Token: "fixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		body := fmt.Sprintf(`{"data":{"nodes":[{"id":"A1","__typename":"User","login":"x"}],"rateLimit":{"cost":3,"remaining":18000,"limit":20000,"resetAt":%q}}}`, time.Now().UTC().Add(time.Hour).Format(time.RFC3339))
		return &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}})
	if _, e := c.AnalyticsNodes(ctx, []string{"A1"}, true); e != nil {
		t.Fatal(e)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.charges) != 1 || !o.charges[0].measured || o.charges[0].cost != 3 || o.charges[0].ended.IsZero() {
		t.Fatal("successful actual actor request remained unresolved", o.charges)
	}
}

func TestFinitePreliminaryGraphQuotaProbeCannotOutliveBorrowedObservation(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	ctx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	scope := sha256.Sum256([]byte("ghs_fixture"))
	now := time.Now().UTC()
	early := now.Add(350 * time.Millisecond)
	o.verified = map[finiteBalanceKey]OrgQuotaWindow{{scope, "graphql"}: {20000, 19000, early, now}}
	blocked, release, e := enterFiniteProvider(ctx, "graphql")
	if e != nil {
		t.Fatal(e)
	}
	_ = blocked
	defer release()
	var graphRequests atomic.Int32
	c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/graphql" {
			graphRequests.Add(1)
			return nil, errors.New("expired observation sent a paid probe")
		}
		body := fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":18500,"reset":%d},"graphql":{"limit":0,"remaining":0,"reset":%d}}}`, now.Add(time.Hour).Unix(), now.Add(time.Hour).Unix())
		return &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}).OrgExpansionClient()
	_, ok, _ := o.FreshPermit(ctx, c, func() bool { return true })
	if ok || graphRequests.Load() != 0 || time.Now().Before(early) {
		t.Fatal("borrowed GraphQL proof exceeded its reset", ok, graphRequests.Load())
	}
}
func TestFiniteRegularPeerYieldsAtWireBoundaryWhilePrimaryCanPreempt(t *testing.T) {
	root, o := WithOrgFiniteProvider(t.Context(), nil)
	p := &finitePermit{scope: sha256.Sum256([]byte("fixture")), from: time.Now(), until: time.Now().Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	lowCtx := context.WithValue(root, finitePermitKey{}, p)
	low, stop, e := enterFiniteProvider(lowCtx, "graphql")
	if e != nil {
		t.Fatal(e)
	}
	regular := make(chan func(), 1)
	go func() {
		_, done, e := enterFiniteProvider(root, "graphql")
		if e == nil {
			regular <- done
		}
	}()
	select {
	case <-low.Done():
		t.Fatal("ordinary work preempted a short admitted query", context.Cause(low))
	case <-time.After(450 * time.Millisecond):
	}
	urgent := make(chan func(), 1)
	go func() {
		_, done, e := enterFiniteProvider(WithPrimaryHTTPActivity(root, NewOrgHistoryActivity()), "graphql")
		if e == nil {
			urgent <- done
		}
	}()
	select {
	case <-low.Done():
	case <-time.After(time.Second):
		t.Fatal("regular grace delayed actual primary")
	}
	stop()
	select {
	case done := <-urgent:
		done()
	case <-time.After(time.Second):
		t.Fatal("primary did not start")
	}
	select {
	case done := <-regular:
		done()
	case <-time.After(time.Second):
		t.Fatal("regular did not resume")
	}
	if o.Metrics()["primary_preemptions"] == 0 {
		t.Fatal("priority not charged to its actual class")
	}
}
func TestFiniteSiblingProviderThrottleCannotWithdrawAnotherPeer(t *testing.T) {
	root, _ := WithOrgFiniteProvider(t.Context(), nil)
	r := OrgRepository{ID: 17, NodeID: "R17", FullName: "example/peer"}
	root = WithOrgID(WithOrgRepository(root, r), 42)
	p := &finitePermit{scope: sha256.Sum256([]byte("ghs_fixture")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	low := context.WithValue(root, finitePermitKey{}, p)
	started := make(chan struct{})
	c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/rate_limit" {
			body := fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19000,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
			return &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
		}
		close(started)
		<-req.Context().Done()
		return nil, context.Cause(req.Context())
	})}}).OrgExpansionClient()
	result := make(chan error, 1)
	go func() { result <- c.ConfirmOrgRepository(low, r) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("sibling did not reach its confirmation")
	}
	first := errors.Join(errOrgIdentity, &RequestError{Status: 429, Headers: http.Header{"Retry-After": []string{"22"}}})
	noteFiniteProviderStop(root, first)
	select {
	case e := <-result:
		if e == nil || IsOrgIdentityError(e) || !IsFiniteProviderCooldown(e) || OrgProviderRetryAt(e, time.Now()).IsZero() {
			t.Fatal("sibling inherited other repo denial or lost real backoff", e)
		}
	case <-time.After(time.Second):
		t.Fatal("sibling confirmation did not release")
	}
}

func TestFiniteOverlapCountsActiveBodyReadsAndExcludesOpenIdleBody(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	p := &finitePermit{}
	low, _ := http.NewRequestWithContext(context.WithValue(ctx, finitePermitKey{}, p), "GET", "https://api.github.com/repos/example/test/issues/7", nil)
	high, _ := http.NewRequestWithContext(WithPrimaryHTTPActivity(ctx, NewOrgHistoryActivity()), "POST", "https://api.github.com/graphql", nil)
	rd, wr := io.Pipe()
	defer rd.Close()
	defer wr.Close()
	resp, e := observeFiniteWire(low).do(func() (*http.Response, error) { return &http.Response{Body: rd}, nil })
	if e != nil {
		t.Fatal(e)
	}
	highWire := observeFiniteWire(high)
	highWire.mark(1, true)
	defer highWire.mark(-1, false)
	time.Sleep(3 * time.Millisecond)
	if got := o.Metrics()["primary_content_http_overlap_ms"]; got != 0 {
		t.Fatal("idle body counted", got)
	}
	done := make(chan error, 1)
	go func() { _, e := resp.Body.Read(make([]byte, 1)); done <- e }()
	deadline := time.Now().Add(time.Second)
	for o.Metrics()["primary_content_http_overlap_ms"] < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if _, e = wr.Write([]byte{1}); e != nil {
		t.Fatal(e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	m := o.Metrics()
	if m["primary_content_http_overlap_ms"] < 2 || m["finite_requests"] != 1 {
		t.Fatal("body accounting", m)
	}
}
