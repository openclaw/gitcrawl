package github

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestFiniteRequiredIssuePageSurvivesDeclinedSpeculativeGraphRoom(t *testing.T) {
	ctx, _ := WithOrgFiniteProvider(WithOrgID(WithOrgRepository(t.Context(), orgGuardWant), 99), nil)
	ctx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	p := &finitePermit{scope: sha256.Sum256([]byte("ghs_fixture")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 1000, graph: 4, allowed: func() bool { return true }}
	ctx = context.WithValue(ctx, finitePermitKey{}, p)
	lists := 0
	tr := publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		body := ""
		switch req.URL.Path {
		case "/rate_limit":
			body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19000,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
		case "/repos/fixture/repo/issues":
			lists++
			body = `[{"number":4,"id":4444,"node_id":"PR_4","updated_at":"2024-01-01T00:00:00Z","repository_url":"https://api.github.com/repos/fixture/repo","pull_request":{"url":"https://api.github.com/repos/fixture/repo/pulls/4"}}]`
		default:
			return nil, fmt.Errorf("unexpected required backing request %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Request: req, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
	})
	c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: tr}}).OrgExpansionClient()
	ns := []int{3, 4, 5, 6, 7, 8}
	ctx = c.WithFiniteBackingPrefetch(ctx, ns)
	if ctx.Value(backingPrefetchKey{}) != nil {
		t.Fatal("fixture unexpectedly authorized speculative GraphQL")
	}
	ctx = c.WithFiniteBackingPageCandidates(ctx, 9, ns, nil)
	proof := OrgBackingPrefetch{}
	if err := c.ResolveFiniteBackingPage(ctx, "fixture", "repo", ns, &proof); err != nil || lists != 1 || proof.PageRequests != 1 || proof.PagePhase != "after_graph" || proof.Rows[1]["node_id"] != "PR_4" || proof.Rows[0] != nil {
		t.Fatal("required finite page", err, lists, proof)
	}
	another := OrgBackingPrefetch{}
	if err := c.ResolveFiniteBackingPage(ctx, "fixture", "repo", ns, &another); err != nil || lists != 1 || another.PageRequests != 0 {
		t.Fatal("fresh result object paid for the same plan twice", err, lists)
	}
	if err := c.ResolveFiniteBackingPage(ctx, "fixture", "repo", ns, &proof); err != nil || lists != 1 {
		t.Fatal("paid for a second page", err, lists)
	}
}
