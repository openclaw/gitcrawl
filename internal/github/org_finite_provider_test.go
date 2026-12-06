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
	endLow, endHigh := finiteWire(lowReq), finiteWire(hiReq)
	time.Sleep(3 * time.Millisecond)
	endHigh()
	endLow()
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
	_, done, e := enterFiniteProvider(root, "core")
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
				_, ok, e = o.FreshPermit(ctx, c, func() bool { return true })
				if e != nil || ok {
					t.Fatal("replayed same-source quota accepted", e, ok)
				}
			}
		})
	}
}
