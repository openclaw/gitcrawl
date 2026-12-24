package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestOrgProductiveQuotaMeterAndHeadroom(t *testing.T) {
	reset := time.Now().UTC().Add(45 * time.Minute).Truncate(time.Second)
	token := "ghs_not_for_receipts"
	calls, credentials := 0, 0
	contentRemaining := 19760
	contentCost := `"cost":7,`
	wantHTTPFailure := false
	probeRemaining := 19800
	transport := publicOrgTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		h := http.Header{}
		status := 200
		body := "{}"
		switch r.URL.Path {
		case "/rate_limit":
			body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":18101,"reset":%d}}}`, reset.Unix())
		case "/repos/a/b/issues/1":
			h.Set("X-RateLimit-Resource", "core")
			h.Set("X-RateLimit-Limit", "20000")
			h.Set("X-RateLimit-Remaining", "18100")
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		case "/graphql":
			b, _ := io.ReadAll(r.Body)
			remaining, cost := probeRemaining, `"cost":1,`
			if strings.Contains(string(b), "viewer") {
				remaining, cost = contentRemaining, contentCost
				if wantHTTPFailure {
					status = 429
					body = "not_for_receipts"
					break
				}
			}
			body = fmt.Sprintf(`{"data":{"rateLimit":{%s"remaining":%d,"limit":20000,"resetAt":%q},"viewer":{}}}`, cost, remaining, reset.Format(time.RFC3339))
		default:
			t.Fatal("unexpected route")
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: h, Request: r}, nil
	})
	c := New(Options{TokenProvider: func(context.Context) (string, error) { credentials++; return token, nil }, HTTPClient: &http.Client{Transport: transport}}).OrgExpansionClient()
	ctx, m := WithOrgQuotaMeter(t.Context())
	var data map[string]any
	if _, _, ok := c.OrgExpansionHeadroom(time.Now()); ok {
		t.Fatal("headroom without observed windows")
	}
	if _, err := c.GetIssue(ctx, "a", "b", 1, nil); err != nil {
		t.Fatal(err)
	}
	dispatch := func() error {
		return c.doGraphQL(context.WithValue(ctx, graphQLRequestEstimateKey{}, 16), "query { viewer { id } rateLimit {cost remaining limit resetAt} }", nil, nil, &data)
	}
	if err := dispatch(); err != nil {
		t.Fatal(err)
	}
	u := m.Snapshot()
	if u.Attempts != 2 || u.EstimatedPoints != 17 || u.MeasuredRequests != 2 || u.MeasuredPoints != 8 || u.UnmeasuredRequests != 0 || u.UnmeasuredEstimatedPoints != 0 || u.SharedWindowDelta == nil || *u.SharedWindowDelta != 40 || u.GraphQL == nil || u.GraphQL.Remaining != 19760 {
		t.Fatalf("bad measured/subtotal/shared receipt: %+v", u)
	}
	before, lookup := calls, credentials
	// This unowned viewer read was billed in full but is not productive history.
	if core, g, ok := c.OrgExpansionHeadroom(time.Now()); ok || core != 0 || g != 0 {
		t.Fatalf("headroom: %d %d %v", core, g, ok)
	}
	if _, _, ok := c.OrgExpansionHeadroom(time.Now().Add(3 * time.Minute)); ok {
		t.Fatal("stale headroom")
	}
	if calls != before || credentials != lookup {
		t.Fatal("snapshot used provider")
	}
	*u.SharedWindowDelta = 999
	u.GraphQL.Remaining = 0
	if s := m.Snapshot(); *s.SharedWindowDelta != 40 || s.GraphQL.Remaining != 19760 {
		t.Fatal("snapshot aliases mutable state")
	}
	probeRemaining = 19720
	contentRemaining = 19700
	contentCost = ""
	if err := dispatch(); err != nil {
		t.Fatal(err)
	}
	u = m.Snapshot()
	if u.Attempts != 4 || u.MeasuredPoints != 9 || u.UnmeasuredRequests != 1 || u.UnmeasuredEstimatedPoints != 16 || *u.SharedWindowDelta != 100 {
		t.Fatalf("missing actual cost counted as measured: %+v", u)
	}
	// A denied content operation still owns the nested preflight (never an estimated content charge).
	probeRemaining = 10015
	var denied *RateLimitReserveError
	if e := dispatch(); !errors.As(e, &denied) || denied.Reserve != 10000 {
		t.Fatalf("50%% dispatch floor: %v", e)
	}
	u = m.Snapshot()
	if u.Attempts != 5 || u.MeasuredPoints != 10 || u.UnmeasuredRequests != 1 {
		t.Fatalf("phantom content cost: %+v", u)
	}
	// A new credential has a distinct window and no old core observation. On an HTTP error the dispatched call keeps its estimate.
	token = "ghs_rotated_not_for_receipts"
	probeRemaining = 19998
	wantHTTPFailure = true
	if e := dispatch(); e == nil {
		t.Fatal("expected HTTP error")
	}
	u = m.Snapshot()
	if u.Attempts != 7 || u.MeasuredPoints != 11 || u.UnmeasuredRequests != 2 || u.UnmeasuredEstimatedPoints != 32 || u.SharedWindowDelta != nil {
		t.Fatalf("failed dispatch/refill comparison: %+v", u)
	}
	if _, _, ok := c.OrgExpansionHeadroom(time.Now()); ok {
		t.Fatal("borrowed credential balance or unknown dispatch")
	}
	raw, _ := json.Marshal(u)
	if strings.Contains(string(raw), "not_for_receipts") {
		t.Fatal("credential/prose in receipt")
	}
}

func TestOrgProductivePartialActorCostAndCache(t *testing.T) {
	for _, tc := range []struct {
		name, rate       string
		cached           bool
		measured, points int
	}{
		{"partial error with measured cost", `"cost":5`, false, 1, 5}, {"explicit zero", `"cost":0`, false, 1, 0}, {"case alias", `"Cost":5`, false, 0, 0}, {"unknown", `"cost":null`, false, 0, 0}, {"cache cannot establish charge", `"cost":5`, true, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(Options{Token: "fixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
				h := http.Header{}
				if tc.cached {
					h.Set("Age", "40")
				}
				return &http.Response{Request: r, StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(`{"data":{"rateLimit":{` + tc.rate + `}},"errors":[{"type":"RATE_LIMITED","message":"not for receipt"}]}`))}, nil
			})}})
			ctx, m := WithOrgQuotaMeter(WithOrgActors(t.Context(), nil))
			if _, e := c.AnalyticsNodes(ctx, []string{"N"}, true); e == nil {
				t.Fatal("expected throttle")
			}
			u := m.Snapshot()
			if u.Attempts != 1 || u.MeasuredRequests != tc.measured || u.MeasuredPoints != tc.points || u.UnmeasuredRequests != 1-tc.measured || u.UnmeasuredEstimatedPoints != u.UnmeasuredRequests || u.GraphQL != nil || u.SharedWindowDelta != nil {
				t.Fatalf("bad receipt: %+v", u)
			}
		})
	}
}

func TestOrgProductiveSharedWindowIncomparable(t *testing.T) {
	c := New(Options{})
	ctx, m := WithOrgQuotaMeter(t.Context())
	reset := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	// Two overlapping attempts whose response bodies are read in the opposite
	// order still own both reported costs, but not a comparable balance delta.
	dispatch := func() *http.Response {
		r, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.invalid/graphql", nil)
		r, _ = c.orgQuotaDispatch(r, "fixture", "graphql", 1, orgDispatchBudget{})
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{}}
	}
	receipt := func(r *http.Response, rem int, at time.Time) {
		orgQuotaResponse(r, json.RawMessage(fmt.Sprintf(`{"rateLimit":{"cost":1,"remaining":%d,"limit":2000,"resetAt":%q}}`, rem, at.Format(time.RFC3339))))
	}
	a, b := dispatch(), dispatch()
	receipt(b, 1900, reset)
	receipt(a, 1901, reset)
	receipt(dispatch(), 1890, reset)
	s := m.Snapshot()
	if s.SharedWindowDelta != nil || s.MeasuredPoints != 3 || s.GraphQL.Remaining != 1890 {
		t.Fatalf("crossed response ordering: %+v", s)
	}
	ctx, m = WithOrgQuotaMeter(t.Context())
	receipt(dispatch(), 1950, reset)
	receipt(dispatch(), 1990, reset.Add(time.Hour))
	s = m.Snapshot()
	if s.SharedWindowDelta != nil || s.MeasuredPoints != 2 {
		t.Fatalf("compared different reset windows: %+v", s)
	}
}

func TestOrgQuotaReplayTransport(t *testing.T) {
	reset := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	const id = "1:AB:3:4:5"
	coreID, contentID := "1:2:3:4:6", id
	probes, contents, issues, coreProbes := 0, 0, 0, 0
	standalone := New(Options{Token: "fixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
		h := http.Header{}
		h.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		body := "{}"
		switch r.URL.Path {
		case "/rate_limit":
			coreProbes++
			body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19000,"reset":%d}}}`, reset.Unix())
		case "/repos/a/b/issues/1":
			issues++
			h.Set("X-GitHub-Request-Id", coreID)
			h.Set("X-RateLimit-Resource", "core")
			h.Set("X-RateLimit-Limit", "20000")
			h.Set("X-RateLimit-Remaining", "19000")
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		case "/graphql":
			b, _ := io.ReadAll(r.Body)
			cost := 1
			if strings.Contains(string(b), "orderBy:") {
				contents++
				cost = 5
				h.Set("X-GitHub-Request-Id", contentID)
			} else {
				probes++
				h.Set("X-GitHub-Request-Id", fmt.Sprintf("F:F:F:F:%X", probes))
			}
			body = fmt.Sprintf(`{"data":{`+productiveRepositoryJSON+`,"rateLimit":{"cost":%d,"limit":20000,"remaining":19000,"resetAt":%q}}}`, cost, reset.Format(time.RFC3339))
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		return &http.Response{Request: r, StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}})
	c := standalone.OrgExpansionClient()
	ctx, m := WithOrgQuotaMeter(t.Context())
	core := func() {
		t.Helper()
		if _, e := c.GetIssue(ctx, "a", "b", 1, nil); e != nil {
			t.Fatal(e)
		}
	}
	gql := func() {
		t.Helper()
		if e := productiveDiscovery(c, ctx); e != nil {
			t.Fatal(e)
		}
	}
	headroom := func(want bool) {
		t.Helper()
		if _, _, ok := c.OrgExpansionHeadroom(time.Now()); ok != want {
			t.Fatalf("headroom available: %v, want %v", ok, want)
		}
	}
	core()
	gql()
	headroom(true)
	contentID = strings.ToLower(id)
	gql()
	headroom(false)
	if u := m.Snapshot(); u.Attempts != 4 || u.MeasuredRequests != 3 || u.MeasuredPoints != 7 || u.UnmeasuredRequests != 1 || u.UnmeasuredEstimatedPoints != 1 {
		t.Fatalf("duplicate charged: %+v", u)
	}
	ctx, m = WithOrgQuotaMeter(t.Context())
	gql()
	headroom(false)
	if u := m.Snapshot(); u.Attempts != 2 || u.MeasuredRequests != 1 || u.MeasuredPoints != 1 || u.UnmeasuredRequests != 1 {
		t.Fatalf("duplicate across cycle meters: %+v", u)
	}
	contentID = "1:AB:3:4:7"
	gql()
	headroom(true)
	core()
	headroom(false)
	coreID = contentID
	core()
	headroom(false)
	coreID = "1:AB:3:4:8"
	core()
	headroom(true)
	if u := m.Snapshot(); u.Attempts != 4 || u.MeasuredRequests != 3 || u.MeasuredPoints != 7 || u.UnmeasuredRequests != 1 {
		t.Fatalf("distinct ID not measured: %+v", u)
	}
	ctx, m = WithOrgQuotaMeter(t.Context())
	for range 2 {
		if err := productiveDiscovery(standalone, ctx); err != nil {
			t.Fatal(err)
		}
	}
	if u := m.Snapshot(); u.Attempts != 2 || u.MeasuredRequests != 1 || u.MeasuredPoints != 5 || u.UnmeasuredRequests != 1 {
		t.Fatalf("standalone repeated request ID: %+v", u)
	}
	if probes != 4 || contents != 6 || issues != 4 || coreProbes != 4 {
		t.Fatalf("unexpected network: graphql probes=%d content=%d issues=%d core probes=%d", probes, contents, issues, coreProbes)
	}
}

func TestOrgQuotaReplayBoundAndConcurrency(t *testing.T) {
	var r orgQuotaReplay
	accept := func(k orgQuotaReceiptID, clock func() time.Time) bool { return r.rejection(k, clock) == "" }
	now := time.Now()
	clock := func() time.Time { return now }
	key := orgQuotaReceiptID{id: "1:2:3:4:5"}
	results := make(chan bool, 32)
	for range cap(results) {
		go func() { results <- accept(key, clock) }()
	}
	accepted := 0
	for range cap(results) {
		if <-results {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("%d simultaneous accepts", accepted)
	}
	other := key
	other.scope[0] = 1
	if !accept(other, clock) || accept(key, clock) {
		t.Fatal("credential rotation either borrowed or forgot an identity")
	}
	for i := len(r.seen); i < orgQuotaReplayCapacity; i++ {
		if !accept(orgQuotaReceiptID{id: fmt.Sprint(i)}, clock) {
			t.Fatal("unexpected saturation")
		}
	}
	overflow := orgQuotaReceiptID{id: "F:F:F:F:0"}
	now = now.Add(time.Second)
	if r.rejection(overflow, clock) != "replay_capacity" || r.rejection(key, clock) != "replay" || len(r.seen) > orgQuotaReplayCapacity {
		t.Fatal("evicted live identity at saturation")
	}
	now = now.Add(orgQuotaFreshness + orgQuotaDateSkew - time.Millisecond)
	if got := r.rejection(overflow, clock); got != "replay_capacity" {
		t.Fatalf("saturated replay reason = %q", got)
	}
	now = now.Add(orgQuotaFreshness + orgQuotaDateSkew)
	if got := r.rejection(overflow, clock); got != "replay_capacity" {
		t.Fatalf("saturated replay at the expiry instant = %q", got)
	}
	now = now.Add(orgQuotaFreshness + orgQuotaDateSkew + time.Nanosecond)
	if !accept(overflow, clock) {
		t.Fatal("did not recover after freshness horizon")
	}
}
