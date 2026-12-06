package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFinitePrimaryGraphPreflightPreservesConcurrentFundedRESTContent(t *testing.T) {
	ctx, coord := WithOrgFiniteProvider(t.Context(), nil)
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	lowStart, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	transport := publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		var body string
		switch req.URL.Path {
		case "/rate_limit":
			body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19000,"reset":%d},"graphql":{"limit":20000,"remaining":19000,"reset":%d}}}`, time.Now().Add(time.Hour).Unix(), time.Now().Add(time.Hour).Unix())
		case "/repos/example/peer/issues/1":
			once.Do(func() { close(lowStart) })
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-release:
			}
			body = `{"id":23,"number":1,"node_id":"PR_1","repository_url":"https://api.github.com/repos/example/peer","pull_request":{"url":"https://api.github.com/repos/example/peer/pulls/1"}}`
		case "/graphql":
			var query struct{ Query string }
			if e := json.NewDecoder(req.Body).Decode(&query); e != nil || !strings.Contains(query.Query, "orderBy:") {
				return nil, fmt.Errorf("expected actual primary discovery: %v", e)
			}
			time.Sleep(4 * time.Millisecond)
			body = `{"data":{"rateLimit":{"limit":20000,"remaining":19000,"cost":1,"resetAt":"2099-01-01T00:00:00Z"},"repository":{"databaseId":1,"id":"R_1","nameWithOwner":"example/main","isPrivate":false,"visibility":"PUBLIC","issues":{"totalCount":1,"nodes":[{"number":9,"updatedAt":"2024-01-01T00:00:00Z"}],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}}`
		default:
			return nil, fmt.Errorf("unexpected route %s", req.URL.Path)
		}
		return &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	opts := Options{RateLimitReserve: 500, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: transport}}
	low := WithOrgRepository(ctx, OrgRepository{ID: 2, NodeID: "R_2", FullName: "example/peer"})
	p := &finitePermit{scope: sha256.Sum256([]byte("ghs_fixture")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	low = context.WithValue(low, finitePermitKey{}, p)
	finished := make(chan error, 1)
	go func() {
		_, err := New(opts).OrgExpansionClient().GetOrgBackingIssue(low, "example", "peer", 1, nil)
		finished <- err
	}()
	select {
	case <-lowStart:
	case e := <-finished:
		t.Fatalf("finite content refused before primary: %v", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	primary := WithPrimaryHTTPActivity(WithOrgRepository(ctx, OrgRepository{ID: 1, NodeID: "R_1", FullName: "example/main"}), NewOrgHistoryActivity())
	page, err := New(opts).UpdatedNumbers(primary, "example", "main", "issues", "", time.Time{})
	close(release)
	lowErr := <-finished
	if err != nil || lowErr != nil || len(page.Numbers) != 1 || page.Numbers[0] != 9 {
		t.Fatalf("primary=%v actual finite content=%v page=%+v", err, lowErr, page)
	}
	m := coord.Metrics()
	if m["primary_graph_quota_probe_with_finite_core"] < 1 || m["primary_content_http_overlap_ms"] < 1 || m["primary_preemptions"] != 0 {
		t.Fatal("redundant core preemption or unobserved real overlap", m)
	}
}

func TestFinitePrimaryGraphBalanceHoldsNewRESTAndHonorsSharedCooldown(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	ctx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	p := &finitePermit{until: time.Now().Add(time.Minute), allowed: func() bool { return true }}
	low := context.WithValue(ctx, finitePermitKey{}, p)
	existing, done, e := enterFiniteProvider(low, "core")
	if e != nil {
		t.Fatal(e)
	}
	defer done()
	primary := WithPrimaryHTTPActivity(ctx, NewOrgHistoryActivity())
	graph, finishGraph, e := enterFiniteProvider(primary, "graphql")
	if e != nil {
		t.Fatal(e)
	}
	defer finishGraph()
	_, finishProbe, e := enterFiniteRequest(graph, "core", 0)
	if e != nil {
		t.Fatal(e)
	}
	if existing.Err() != nil {
		t.Fatal("existing low content canceled")
	}
	entered := make(chan struct{})
	go func() {
		_, release, err := enterFiniteProvider(low, "core")
		if err == nil {
			release()
			close(entered)
		}
	}()
	select {
	case <-entered:
		t.Fatal("new content entered during primary quota read")
	case <-time.After(10 * time.Millisecond):
	}
	finishProbe()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	o.mu.Lock()
	o.notBefore = time.Now().Add(time.Minute)
	o.mu.Unlock()
	if _, release, e := enterFiniteRequest(graph, "core", 0); !IsFiniteProviderCooldown(e) {
		release()
		t.Fatal("shared throttle bypassed", e)
	}
}
