package github

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestOrgActorTypedThrottlesIncludePreflight(t *testing.T) {
	const rejected = `{"errors":[{"type":"FORBIDDEN","message":"private prose","path":["private path"]},{"type":"RATE_LIMITED","message":"private detail"}]}`
	for _, tc := range []struct {
		name, kind string
		preflight  bool
	}{
		{"HTTP content", "http", false}, {"HTTP preflight", "http", true}, {"GraphQL content", "graphql", false}, {"GraphQL preflight", "graphql", true}, {"reserve preflight", "reserve", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			reset := now.Add(4 * time.Hour)
			probes, content := 0, 0
			c := New(Options{Token: "fixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
				b, _ := io.ReadAll(r.Body)
				isContent := strings.Contains(string(b), "nodes(ids:")
				if isContent {
					content++
				} else {
					probes++
				}
				h := http.Header{}
				status := 200
				remaining := 2000
				if tc.kind == "reserve" {
					remaining = 1000
				}
				body := fmt.Sprintf(`{"data":{"rateLimit":{"cost":1,"remaining":%d,"limit":2000,"resetAt":%q}}}`, remaining, reset.Format(time.RFC3339))
				if tc.preflight != isContent {
					switch tc.kind {
					case "http":
						status = 429
						h.Set("Retry-After", "3600")
						h.Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
						h.Set("X-RateLimit-Remaining", "0")
						h.Set("Link", "private link")
						body = "private prose"
					case "graphql":
						h.Set("X-RateLimit-Remaining", "0")
						h.Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
						body = rejected
					}
				}
				return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}}).OrgExpansionClient()
			nodes, err := c.AnalyticsNodes(WithOrgActors(t.Context(), nil), []string{"N1", "N2"}, true)
			if nodes != nil || err == nil || probes != 1 || (content == 1) == tc.preflight || strings.Contains(fmt.Sprintf("%v %#v", err, err), "private") {
				t.Fatalf("unexpected actor result: %v, %v, probes=%d content=%d", nodes, err, probes, content)
			}
			want := reset
			switch tc.kind {
			case "http":
				var q *RequestError
				if !errors.As(err, &q) || !IsRateLimited(err) || len(q.Headers) != 3 || q.Body != "" || strings.Contains(fmt.Sprintf("%#v", q), "private") {
					t.Fatal("unsafe or untyped HTTP error", err)
				}
			case "reserve":
				var q *RateLimitReserveError
				if !errors.As(err, &q) || q.Reserve != 1000 {
					t.Fatal("untyped reserve", err)
				}
			case "graphql":
				if !IsRateLimited(err) {
					t.Fatal("untyped GraphQL throttle", err)
				}
				want = reset
			}
			if got := OrgRetryAt(err, now); !got.Equal(want) {
				t.Fatalf("deadline %v, want %v", got, want)
			}
		})
	}
}
