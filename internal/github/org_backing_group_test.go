package github

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOrgBackingIssueGroupFreshQuotaAndExactOwners(t *testing.T) {
	run := func(remaining int, corrupt bool, window time.Duration, block ...time.Duration) ([]map[string]any, error, int32, int32, int32) {
		var probes, parents, active, peak atomic.Int32
		c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
			if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer ghs_fixture" {
				return nil, fmt.Errorf("wrong fixture request")
			}
			var body string
			if r.URL.Path == "/rate_limit" {
				probes.Add(1)
				body = fmt.Sprintf(`{"resources":{"core":{"limit":100,"remaining":%d,"reset":%d}}}`, remaining, time.Now().Add(time.Hour).Unix())
			} else {
				n, e := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/repos/fixture/repo/issues/"))
				if e != nil {
					return nil, e
				}
				parents.Add(1)
				a := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); a > old; old = peak.Load() {
					if peak.CompareAndSwap(old, a) {
						break
					}
				}
				select {
				case <-r.Context().Done():
					return nil, r.Context().Err()
				case <-time.After(15 * time.Millisecond):
				}
				repo := "fixture/repo"
				node := fmt.Sprint("PR_", n)
				if corrupt && n == 2 {
					node = "PR_different" // structurally valid but not the attested GraphQL node
				}
				body = fmt.Sprintf(`{"id":%d,"number":%d,"node_id":"%s","repository_url":"https://api.github.com/repos/%s","pull_request":{"url":"https://api.github.com/repos/fixture/repo/pulls/%d"}}`, 300+n, n, node, repo, n)
			}
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
		})}}).OrgExpansionClient()
		bounded, stop := context.WithTimeout(t.Context(), window)
		if len(block) > 0 {
			c.reserve.requestMu.Lock()
			go func() { time.Sleep(block[0]); c.reserve.requestMu.Unlock() }()
		}
		defer stop()
		ctx := WithOrgRepository(bounded, OrgRepository{ID: 1, NodeID: "repo1", FullName: "fixture/repo"})
		ids := []int{4, 2, 6, 1, 7, 3, 5, 8}
		members := make([]OrgBackingMember, len(ids))
		for i, n := range ids {
			members[i] = OrgBackingMember{Number: n, NodeID: fmt.Sprint("PR_", n)}
		}
		v, e := c.GetOrgBackingIssueGroup(ctx, "fixture", "repo", members)
		return v, e, probes.Load(), parents.Load(), peak.Load()
	}
	rows, e, probes, parents, peak := run(80, false, 20*time.Second)
	if e != nil || probes != 8 || parents != 8 || peak < 2 || peak > 4 || len(rows) != 8 {
		t.Fatal(e, probes, parents, peak)
	}
	if fmt.Sprint(rows[0]["number"]) != "4" || fmt.Sprint(rows[6]["number"]) != "5" {
		t.Fatal("results not ordered by selected native parent")
	}
	rows, e, _, parents, _ = run(53, false, 20*time.Second)
	if e == nil || rows != nil || parents != 0 {
		t.Fatal("sibling room not reserved", e, parents)
	}
	rows, e, _, parents, _ = run(80, true, 20*time.Second)
	if e == nil || rows != nil || !IsOrgIdentityError(e) || parents > 4 {
		t.Fatal("foreign owner failed to withdraw", e)
	}
	rows, e, probes, parents, peak = run(80, false, time.Second)
	if e != nil || len(rows) != 8 || probes != 8 || parents != 8 || peak != 1 {
		t.Fatal("shortened grant did not retain serial native requests", e, probes, peak)
	}

	rows, e, probes, parents, peak = run(80, false, 6*time.Second+30*time.Millisecond, 100*time.Millisecond)
	if e != nil || len(rows) != 8 || peak != 1 || probes != 8 || parents != 8 {
		t.Fatal("mutex wait consumed the funded window", e, probes, peak)
	}

}

func TestOrgBackingErrorsKeepLongestThrottleAndIdentity(t *testing.T) {
	now := time.Now()
	short := &RequestError{Status: 429, Headers: http.Header{"Retry-After": {"5"}}}
	long := &RequestError{Status: 403, Headers: http.Header{"Retry-After": {"12"}}}
	for _, order := range [][]error{{short, errOrgIdentity, long}, {long, short, errOrgIdentity}, {errOrgIdentity, long, short}} {
		err := orgBackingErrors(order[0], order, now)
		if !IsOrgIdentityError(err) || !OrgRetryAt(err, now).Equal(now.Add(12*time.Second)) {
			t.Fatal("lost independent refusal or provider deadline", order)
		}
	}
}

func TestOrgBackingCompatibilityQuotaKeepsLowestActiveSibling(t *testing.T) {
	now := time.Now()
	base := RateLimitSnapshot{Host: "api.github.com", Resource: "core", Limit: 100, ResetAt: now.Add(time.Hour)}
	row := func(token string, balance int, expiry time.Time) backingQuotaObservation {
		v := base
		v.Remaining = balance
		v.ResetAt = expiry
		return backingQuotaObservation{token, v}
	}
	hi := row("fixture-one", 80, base.ResetAt)
	lo := row("fixture-one", 48, base.ResetAt)
	other := row("fixture-two", 89, base.ResetAt)
	expired := row("fixture-one", 0, now.Add(-time.Second))
	for _, rows := range [][][]backingQuotaObservation{{{lo}, {hi, expired}, {other}}, {{hi, expired}, {other}, {lo}}} {
		observed := map[string]int{}
		calls := 0
		publishBackingQuota(rows, func(token string, q RateLimitSnapshot) { observed[token] = q.Remaining; calls++ }, now)
		if calls != 2 || observed["fixture-one"] != 48 || observed["fixture-two"] != 89 {
			t.Fatal("published wrong per-account balance", calls, observed)
		}
	}
}
