package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestOrgExpansionDecisionReasons(t *testing.T) {
	c := New(Options{}).OrgExpansionClient()
	now := time.Now().UTC().Truncate(time.Second)
	reset := now.Add(time.Hour)
	history, _ := WithOrgQuotaMeter(t.Context())
	actors := WithOrgActors(t.Context(), nil)
	const token = "privateFixtureCredential"
	dispatch := func(ctx context.Context, credential, resource string) (*http.Response, *orgQuotaAttempt) {
		req, _ := http.NewRequestWithContext(ctx, "GET", "https://example.invalid/privateFixtureRepo", nil)
		req, a := c.orgQuotaDispatch(req, credential, resource, 1)
		return &http.Response{Request: req, StatusCode: 200, Header: http.Header{"Date": {now.Format(http.TimeFormat)}}}, a
	}
	snapshot := func(core, gql string, ok bool) OrgHeadroomDecision {
		t.Helper()
		_, _, got, d := c.OrgExpansionDecision(now)
		if got != ok || d.Core.State != core || d.GraphQL.State != gql {
			t.Fatalf("got ok=%t %+v, wanted %s/%s/%t", got, d, core, gql, ok)
		}
		raw, _ := json.Marshal(d)
		if strings.Contains(string(raw), "privateFixture") || strings.Contains(string(raw), "1:AB:3:4:5") {
			t.Fatalf("unsafe receipt %s", raw)
		}
		return d
	}
	d := snapshot("missing", "missing", false)
	if d.GuardResetMatch != nil || d.Core.Spendable != nil {
		t.Fatal(d)
	}
	_, core := dispatch(history, token, "core")
	if snapshot("in_flight", "missing", false).Core.Lane != "metered_history" {
		t.Fatal("missing lane")
	}
	core.observeWindow(OrgQuotaWindow{20000, 10000, reset, now})
	d = snapshot("observed", "missing", false)
	if d.Core.Spendable == nil || *d.Core.Spendable != 0 {
		t.Fatal(d)
	}
	body := []byte(fmt.Sprintf(`{"rateLimit":{"cost":1,"limit":20000,"remaining":19800,"resetAt":%q}}`, reset.Format(time.RFC3339)))
	gql, _ := dispatch(actors, token, "graphql")
	gql.Header.Set("Age", "20")
	orgQuotaResponse(gql, body)
	d = snapshot("observed", "suspect_cache", false)
	if d.AttemptScopeMatch == nil || !*d.AttemptScopeMatch || d.GraphQL.Lane != "actors" || d.GraphQL.Spendable != nil {
		t.Fatal(d)
	}
	gql, _ = dispatch(actors, token, "graphql")
	gql.Header.Set("Date", now.Add(-3*time.Minute).Format(http.TimeFormat))
	orgQuotaResponse(gql, body)
	snapshot("observed", "date_out_of_range", false)
	gql, _ = dispatch(actors, token, "graphql")
	orgQuotaResponse(gql, []byte(`{}`))
	snapshot("observed", "missing_or_invalid_window", false)
	gql, _ = dispatch(actors, token, "graphql")
	gql.Header.Set("X-GitHub-Request-Id", "1:AB:3:4:5")
	orgQuotaResponse(gql, body)
	snapshot("observed", "guard_unknown", false)
	c.reserve.bindGraphQLToken(token)
	c.reserve.observeGraphQL(RateLimitSnapshot{Resource: "graphql", Remaining: 10200, Limit: 20000, ResetAt: reset.Add(-time.Second)}, now)
	d = snapshot("observed", "observed", true)
	if d.GuardResetMatch == nil || *d.GuardResetMatch || d.GraphQL.Spendable == nil || *d.GraphQL.Spendable != 200 || !d.ValidUntil.Equal(now.Add(orgQuotaFreshness)) {
		t.Fatal(d)
	}
	c.reserve.observeGraphQL(RateLimitSnapshot{Resource: "graphql", Remaining: 19800, Limit: 20000, ResetAt: reset}, now)
	d = snapshot("observed", "observed", true)
	if d.GraphQL.Spendable == nil || *d.GraphQL.Spendable != 200 || d.GuardResetMatch == nil || !*d.GuardResetMatch || d.GuardScopeMatch == nil || !*d.GuardScopeMatch {
		t.Fatal(d)
	}
	_, _, ok, stale := c.OrgExpansionDecision(now.Add(3 * time.Minute))
	if ok || stale.Core.State != "stale" || stale.GraphQL.State != "stale" || stale.GraphQL.Spendable != nil {
		t.Fatal(stale)
	}
	gql, _ = dispatch(actors, token, "graphql")
	gql.Header.Set("X-GitHub-Request-Id", "1:AB:3:4:5")
	orgQuotaResponse(gql, body)
	snapshot("observed", "replay", false)
	_, _ = dispatch(t.Context(), "next", "core")
	d = snapshot("in_flight", "scope_changed", false)
	if d.AttemptScopeMatch != nil || d.Core.Lane != "" || d.GraphQL.Spendable != nil || d.GuardScopeMatch != nil {
		t.Fatal(d)
	}
}

func TestOrgExpansionDecisionUnanswered(t *testing.T) {
	// The existing REST preflight replaces the core slot too. Block it to
	// distinguish a dispatch waiting for headers from the same failed dispatch.
	entered, release := make(chan struct{}), make(chan struct{})
	calls := 0
	c := New(Options{Token: "privateFixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		close(entered)
		<-release
		return nil, errors.New("privateFixtureFailure")
	})}}).OrgExpansionClient()
	done := make(chan error, 1)
	go func() { _, err := c.GetIssue(t.Context(), "a", "b", 1, nil); done <- err }()
	select {
	case <-entered:
	case e := <-done:
		t.Fatalf("no dispatch: %v", e)
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("no fixture dispatch")
	}
	_, _, _, during := c.OrgExpansionDecision(time.Now())
	close(release)
	if e := <-done; e == nil {
		t.Fatal("transport returned unexpectedly")
	}
	_, _, _, after := c.OrgExpansionDecision(time.Now())
	if calls != 1 || during.Core.State != "in_flight" || after.Core.State != "unanswered" || after.Core.Spendable != nil {
		t.Fatal(calls, during, after)
	}
}

func TestOrgExpansionDecisionPreflight(t *testing.T) {
	calls := 0
	c := New(Options{Token: "fixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Path != "/rate_limit" {
			t.Fatal(r.URL.Path)
		}
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"resources":{"core":{"remaining":19800,"limit":20000}}}`))}, nil
	})}}).OrgExpansionClient()
	if _, e := c.GetRateLimits(t.Context(), nil); e != nil {
		t.Fatal(e)
	}
	_, _, ok, d := c.OrgExpansionDecision(time.Now())
	if ok || calls != 1 || d.Core.State != "quota_preflight_no_window" || d.Core.Spendable != nil || d.GraphQL.State != "missing" {
		t.Fatal(calls, d)
	}
}

func TestOrgQuotaSharedWindowSpan(t *testing.T) {
	c := New(Options{})
	ctx, m := WithOrgQuotaMeter(t.Context())
	now := time.Now().UTC().Truncate(time.Second)
	reset := now.Add(time.Hour)
	receipt := func(remaining int, at, until time.Time) {
		req, _ := http.NewRequestWithContext(ctx, "POST", "https://example.invalid/graphql", nil)
		req, _ = c.orgQuotaDispatch(req, "fixture", "graphql", 1)
		r := &http.Response{Request: req, Header: http.Header{"Date": {at.Format(http.TimeFormat)}}}
		orgQuotaResponse(r, []byte(fmt.Sprintf(`{"rateLimit":{"remaining":%d,"limit":20000,"resetAt":%q}}`, remaining, until.Format(time.RFC3339))))
	}
	receipt(19800, now.Add(-5*time.Second), reset)
	receipt(19799, now.Add(-5*time.Second), reset)
	u := m.Snapshot()
	if u.SharedWindowDelta == nil || u.SharedWindowSpanMS != nil {
		t.Fatal(u)
	}
	receipt(19793, now, reset)
	u = m.Snapshot()
	if u.SharedWindowSpanMS == nil || *u.SharedWindowSpanMS != 5000 || *u.SharedWindowDelta != 7 {
		t.Fatal(u)
	}
	receipt(19998, now, reset.Add(time.Hour))
	u = m.Snapshot()
	if u.SharedWindowSpanMS != nil || u.SharedWindowDelta != nil {
		t.Fatal(u)
	}
}

func TestOrgExpansionGuardedOverlap(t *testing.T) {
	now := time.Now().UTC()
	short, long := now.Add(30*time.Second), now.Add(time.Hour)
	// Mirror an ordinary metered turn: a full probe, a charged dispatch,
	// then an optimistic content balance with a shifted reset and no limit
	// in the history guard. The raw body still has its own valid limit.
	setup := func(probeReset, rawReset time.Time, rawLimit, probeRemaining int) (*Client, *orgQuotaAttempt) {
		c := New(Options{}).OrgExpansionClient()
		ctx, _ := WithOrgQuotaMeter(t.Context())
		req, _ := http.NewRequestWithContext(ctx, "GET", "https://example.invalid", nil)
		_, core := c.orgQuotaDispatch(req, "fixture", "core", 1)
		core.observeWindow(OrgQuotaWindow{20000, 19000, long, now})
		c.reserve.bindGraphQLToken("fixture")
		c.reserve.observeGraphQL(RateLimitSnapshot{Resource: "graphql", Limit: 20000, Remaining: probeRemaining, ResetAt: probeReset}, now)
		if err := c.reserve.beforeObservedGraphQL("fixture", 16); err != nil {
			t.Fatal(err)
		}
		_, gql := c.orgQuotaDispatch(req, "fixture", "graphql", 16)
		gql.observeWindow(OrgQuotaWindow{rawLimit, rawLimit - 1, rawReset, now})
		c.reserve.observeGraphQL(RateLimitSnapshot{Resource: "graphql", Remaining: rawLimit - 1, ResetAt: rawReset}, now)
		return c, gql
	}
	for _, tc := range []struct {
		name                      string
		probe, raw                time.Time
		rawLimit, remaining, want int
	}{
		{"early refill cannot lift probe floor", short, long, 18000, 15016, 5000},
		{"earlier raw reset and larger raw floor", long, short, 24000, 15016, 3000},
		{"last reserved points", short, long, 18000, 10016, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := setup(tc.probe, tc.raw, tc.rawLimit, tc.remaining)
			core, gql, ok, d := c.OrgExpansionDecision(now)
			if !ok || core != 9000 || gql != tc.want || d.GuardResetMatch == nil || *d.GuardResetMatch || !d.ValidUntil.Equal(short) || d.GraphQL.Lane != "metered_history" || c.OrgExpansionAtKnownFloor(now) != (tc.want == 0) {
				t.Fatal(core, gql, d)
			}
			if _, _, ok, _ := c.OrgExpansionDecision(short); ok {
				t.Fatal("credit at first reset")
			}
		})
	}
	for _, tc := range []struct {
		name       string
		breakProof func(*Client, *orgQuotaAttempt)
	}{
		{"rotated guard", func(c *Client, _ *orgQuotaAttempt) {
			c.reserve.bindGraphQLToken("other")
			c.reserve.observeGraphQL(RateLimitSnapshot{Resource: "graphql", Limit: 20000, Remaining: 19000, ResetAt: short}, now)
		}},
		{"mixed attempt credentials", func(c *Client, _ *orgQuotaAttempt) { c.orgBalance.core.scope[0] ^= 1 }},
		{"guard missing budget limit", func(_ *Client, a *orgQuotaAttempt) { a.budget = RateLimitSnapshot{} }},
		{"guard exceeds limit", func(c *Client, _ *orgQuotaAttempt) { c.reserve.graphqlObserved.Remaining = 20001 }},
		{"guard stale", func(c *Client, _ *orgQuotaAttempt) {
			c.reserve.graphqlObservedAt = now.Add(-orgQuotaFreshness - time.Second)
		}},
		{"guard expired", func(c *Client, _ *orgQuotaAttempt) { c.reserve.graphqlObserved.ResetAt = now }},
		{"budget expired", func(_ *Client, a *orgQuotaAttempt) { a.budget.ResetAt = now }},
		{"budget stale", func(_ *Client, a *orgQuotaAttempt) { a.budgetAt = now.Add(-orgQuotaFreshness - time.Second) }},
		{"raw core stale", func(c *Client, _ *orgQuotaAttempt) {
			c.orgBalance.core.window.ObservedAt = now.Add(-orgQuotaFreshness - time.Second)
		}},
		{"raw graphql invalid", func(_ *Client, a *orgQuotaAttempt) { a.window.Remaining = a.window.Limit + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, a := setup(short, long, 18000, 15016)
			tc.breakProof(c, a)
			core, gql, ok, d := c.OrgExpansionDecision(now)
			if ok || core != 0 || gql != 0 || !d.ValidUntil.IsZero() {
				t.Fatal(core, gql, d)
			}
		})
	}
}
