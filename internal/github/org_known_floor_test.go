package github

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

func TestOrgExpansionFloorObservationLifetime(t *testing.T) {
	c := New(Options{}).OrgExpansionClient()
	now := time.Now().UTC().Truncate(time.Second)
	reset := now.Add(time.Hour)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid/graphql", nil)
	dispatch := func(token, resource string) *http.Response {
		r, _ := c.orgQuotaDispatch(req, token, resource, 1, orgDispatchBudget{})
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Date": {now.Format(http.TimeFormat)}}}
	}
	observe := func(r *http.Response, rem int, until time.Time) {
		orgQuotaResponse(r, []byte(fmt.Sprintf(`{"rateLimit":{"cost":1,"remaining":%d,"limit":20000,"resetAt":%q}}`, rem, until.Format(time.RFC3339))))
	}
	a := dispatch("old", "graphql")
	observe(a, 10000, reset)
	if !c.OrgExpansionAtKnownFloor(now) || c.OrgExpansionAtKnownFloor(now.Add(2*time.Minute+time.Second)) || c.OrgExpansionAtKnownFloor(now.Add(-time.Second)) {
		t.Fatal("freshness not respected")
	}
	dispatch("new", "core")
	if c.OrgExpansionAtKnownFloor(now) {
		t.Fatal("borrowed previous credential's observation")
	}
	b := dispatch("new", "graphql")
	observe(b, 10001, reset)
	if c.OrgExpansionAtKnownFloor(now) {
		t.Fatal("above reserve is not a known floor")
	}
	a = dispatch("new", "graphql")
	dispatch("new", "graphql") // latest unanswered dispatch invalidates the previous observation
	observe(a, 9999, reset)
	if c.OrgExpansionAtKnownFloor(now) {
		t.Fatal("stale response superseded the latest dispatch")
	}
	observe(dispatch("new", "graphql"), 9999, now.Add(time.Minute))
	if c.OrgExpansionAtKnownFloor(now.Add(time.Minute)) {
		t.Fatal("used an expired window")
	}
}
