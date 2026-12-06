package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiniteLateBackingPreemptionRetainsEarlierTwelveProvenIdentities(t *testing.T) {
	var calls [17]atomic.Int32
	tr := publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		var body string
		if req.URL.Path == "/rate_limit" {
			body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19900,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
		} else {
			n, e := strconv.Atoi(strings.TrimPrefix(req.URL.Path, "/repos/fixture/repo/issues/"))
			if e != nil || n < 1 || n > 16 {
				return nil, fmt.Errorf("unexpected fixture request")
			}
			seen := calls[n].Add(1)
			if n == 13 && seen == 1 {
				return nil, errors.Join(context.Canceled, ErrFiniteProviderYield)
			}
			body = fmt.Sprintf(`{"id":%d,"number":%d,"node_id":"PR_%d","repository_url":"https://api.github.com/repos/fixture/repo","pull_request":{"url":"https://api.github.com/repos/fixture/repo/pulls/%d"}}`, 100+n, n, n, n)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
	})
	c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: tr}}).OrgExpansionClient()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ctx = WithOrgRepository(ctx, OrgRepository{ID: 1, NodeID: "repo1", FullName: "fixture/repo"})
	retries := 0
	ctx = WithFiniteReadRetry(ctx, func(_ context.Context, e error) bool {
		if errors.Is(e, ErrFiniteProviderYield) && retries < 2 {
			retries++
			return true
		}
		return false
	})
	var members []OrgBackingMember
	for n := 1; n <= 16; n++ {
		members = append(members, OrgBackingMember{Number: n, NodeID: fmt.Sprint("PR_", n)})
	}
	rows, e := c.GetOrgBackingIssueGroup(ctx, "fixture", "repo", members)
	if e != nil || len(rows) != 16 || retries != 1 {
		t.Fatal(e, len(rows), retries)
	}
	for i, member := range members {
		if rows[i]["node_id"] != member.NodeID || i < 12 && calls[i+1].Load() != 1 {
			t.Fatalf("parent %d fetched %d times, node %v", i+1, calls[i+1].Load(), rows[i]["node_id"])
		}
	}
}
