package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestOrgExpansionRESTDispatch(t *testing.T) {
	reset := time.Now().Add(time.Hour).Unix()
	for _, tc := range []struct {
		name, resource string
		reserve        int
		allow          bool
	}{
		{"at rounded floor", fmt.Sprintf(`"core":{"limit":101,"remaining":51,"reset":%d}`, reset), 2, false},
		{"one above rounded floor", fmt.Sprintf(`"core":{"limit":101,"remaining":52,"reset":%d}`, reset), 2, true},
		{"stricter flagship floor", fmt.Sprintf(`"core":{"limit":101,"remaining":80,"reset":%d}`, reset), 80, false},
		{"missing core", "", 1, false},
		{"missing limit", fmt.Sprintf(`"core":{"remaining":100,"reset":%d}`, reset), 1, false},
		{"stale reset", `"core":{"limit":101,"remaining":100,"reset":1}`, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, probes, snapshots := 0, 0, 0
			c := New(Options{RateLimitReserve: tc.reserve, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, UserAgent: "owner-metadata", RateLimit: func(token string, q RateLimitSnapshot) {
				if token != "ghs_fixture" || q.Resource != "core" {
					t.Fatal("observer lost credential or quota")
				}
				snapshots++
			}, HTTPClient: &http.Client{Transport: appTestTransportFunc(func(r *http.Request) (*http.Response, error) {
				if r.Header.Get("Authorization") != "Bearer ghs_fixture" || r.Header.Get("User-Agent") != "owner-metadata" {
					t.Fatal("metadata or credential changed")
				}
				body := `{}`
				switch r.URL.Path {
				case "/rate_limit":
					probes++
					body = `{"resources":{` + tc.resource + `}}`
				case "/repos/a/b/issues/1":
					content++
				default:
					t.Fatalf("unexpected URL: %v", r.URL)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}})
			x := c.OrgExpansionClient()
			_, err := x.GetIssue(t.Context(), "a", "b", 1, nil)
			if (err == nil) != tc.allow || (content == 1) != tc.allow || probes != 1 || (tc.allow && snapshots == 0) {
				t.Fatalf("err=%v probes=%d content=%d observed=%d", err, probes, content, snapshots)
			}
			if c.reserve.percent != 0 || c.graphQLQuotaGuard || c.orgExpansion {
				t.Fatal("changed flagship policy")
			}
			if tc.name == "at rounded floor" {
				if _, err = c.GetIssue(t.Context(), "a", "b", 1, nil); err != nil || content != 1 {
					t.Fatalf("flagship denied: %v", err)
				}
			}
		})
	}
}

func TestOrgExpansionGraphQLDispatch(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		allow        bool
	}{
		{"estimated points leave half", `"limit":2001,"remaining":1017,"resetAt":"2099-01-01T00:00:00Z"`, true},
		{"one point short after estimate", `"limit":2001,"remaining":1016,"resetAt":"2099-01-01T00:00:00Z"`, false},
		{"no limit", `"remaining":2000,"resetAt":"2099-01-01T00:00:00Z"`, false},
		{"stale", `"limit":2001,"remaining":2000,"resetAt":"2001-01-01T00:00:00Z"`, false},
		{"no remaining", `"limit":2001,"resetAt":"2099-01-01T00:00:00Z"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probes, content := 0, 0
			c := New(Options{RateLimitReserve: 10, Token: "fixture", HTTPClient: &http.Client{Transport: appTestTransportFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != "/graphql" {
					t.Fatalf("REST counter used for GraphQL: %v", r.URL)
				}
				b, _ := io.ReadAll(r.Body)
				body := `{"data":{"viewer":{"id":"x"}}}`
				if strings.Contains(string(b), "viewer") {
					content++
				} else if strings.Contains(string(b), "rateLimit") {
					probes++
					body = `{"data":{"rateLimit":{"cost":1,` + tc.fields + `}}}`
				} else {
					t.Fatal("unexpected query")
				}
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}}).OrgExpansionClient()
			ctx := context.WithValue(t.Context(), graphQLRequestEstimateKey{}, 16)
			var out map[string]any
			err := c.doGraphQL(ctx, "query { viewer { id } }", nil, nil, &out)
			if (err == nil) != tc.allow || (content == 1) != tc.allow || probes != 1 {
				t.Fatalf("err=%v probes=%d content=%d", err, probes, content)
			}
			if tc.allow { // A later optimistic sample must not refund the estimate.
				err = c.doGraphQL(ctx, "query { viewer { id } }", nil, nil, &out)
				var floor *RateLimitReserveError
				if !errors.As(err, &floor) || floor.Reserve != 1001 || probes != 2 || content != 1 {
					t.Fatalf("second dispatch: err=%v probes=%d content=%d", err, probes, content)
				}
			}
		})
	}
}

func TestOrgRetryAtPreservesPublicDeadlines(t *testing.T) {
	now := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name                    string
		status                  int
		retry, remaining, reset string
		want                    time.Time
	}{
		{"delta", 429, "7200", "", "", now.Add(2 * time.Hour)},
		{"HTTP date", 403, now.Add(3 * time.Hour).Format(http.TimeFormat), "", "", now.Add(3 * time.Hour)},
		{"exhausted successful response", 200, "", "0", strconv.FormatInt(now.Add(4*time.Hour).Unix(), 10), now.Add(4 * time.Hour)},
		{"both constraints", 429, "20", "0", strconv.FormatInt(now.Add(4*time.Hour).Unix(), 10), now.Add(4 * time.Hour)},
		{"ordinary forbidden", 403, "", "1200", strconv.FormatInt(now.Add(time.Hour).Unix(), 10), time.Time{}},
		{"reset only", 403, "", "0", strconv.FormatInt(now.Add(time.Hour).Unix(), 10), now.Add(time.Hour)},
		{"fallback", 429, "", "", "", now.Add(time.Minute)},
		{"unrelated", 404, "", "", "", time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := publicOrgReply("not forwarded", "")
			r.StatusCode = tc.status
			r.Header.Set("Retry-After", tc.retry)
			r.Header.Set("X-RateLimit-Remaining", tc.remaining)
			r.Header.Set("X-RateLimit-Reset", tc.reset)
			_, err := publicOrgResponse(r)
			if got := OrgRetryAt(fmt.Errorf("catalog: %w", err), now); !got.Equal(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// Production's flagship history client uses a REST preflight for ordinary
// GraphQL traffic (f8f839f). Constructing an expansion client may neither
// replace that policy nor borrow a probe from a rotated credential.
func TestOrgExpansionLeavesFlagshipGraphQLDispatchAndCredentialPolicyAlone(t *testing.T) {
	var paths, tokens []string
	current := "ghs_before"
	c := New(Options{RateLimitReserve: 1000, TokenProvider: func(context.Context) (string, error) { return current, nil }, HTTPClient: &http.Client{Transport: appTestTransportFunc(func(r *http.Request) (*http.Response, error) {
		paths = append(paths, r.URL.Path)
		tokens = append(tokens, r.Header.Get("Authorization"))
		body := `{"resources":{"graphql":{"limit":20000,"remaining":1500,"reset":4070908800}}}`
		if r.URL.Path == "/graphql" {
			b, _ := io.ReadAll(r.Body)
			if strings.Contains(string(b), "viewer") {
				body = `{"data":{"viewer":{"id":"x"}}}`
			} else {
				body = `{"data":{"rateLimit":{"cost":1,"remaining":19000,"limit":20000,"resetAt":"2099-01-01T00:00:00Z"}}}`
				current = "ghs_after"
			}
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})}})
	x := c.OrgExpansionClient()
	var out map[string]any
	if err := c.doGraphQL(t.Context(), "query { viewer { id } }", nil, nil, &out); err != nil || strings.Join(paths, " ") != "/rate_limit /graphql" {
		t.Fatalf("flagship changed: %v paths=%v", err, paths)
	}
	paths, tokens = nil, nil
	if err := x.doGraphQL(t.Context(), "query { viewer { id } }", nil, nil, &out); err == nil || len(paths) != 1 || tokens[0] != "Bearer ghs_before" {
		t.Fatalf("rotated token admitted: %v paths=%v", err, paths)
	}
}

func TestOrgPrimaryConfirmationKeepsFlagshipFloor(t *testing.T) {
	f := orgFixture{t: t, quota: fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":2000,"reset":%d}}}`, time.Now().Add(time.Hour).Unix()), reply: func(*http.Request) orgResponse { return orgResponse{body: orgRow} }}
	c := f.client()
	c.reserve = newRateLimitReserve(1500, nil)
	if e := c.ConfirmOrgPrimary(t.Context(), orgExpected); e != nil {
		t.Fatal(e)
	}
	if e := c.ConfirmOrgRepository(t.Context(), orgExpected); e == nil {
		t.Fatal("expansion ignored its higher floor")
	}
}
func TestOrgThrottleReturnsDurableDeadlineBeforeSliceExpires(t *testing.T) {
	f := orgFixture{t: t, reply: func(*http.Request) orgResponse {
		return orgResponse{status: 429, headers: http.Header{"Retry-After": {"3600"}}}
	}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	now := time.Now()
	_, e := f.client().OrgExpansionClient().GetIssue(ctx, "Example", "demo", 1, nil)
	if limit := OrgRetryAt(e, now); !limit.Equal(now.Add(time.Hour)) || ctx.Err() != nil {
		t.Fatal("throttle deadline replaced", e, limit)
	}
}
func TestOrgRetryAtKeepsLongestJoinedDeadline(t *testing.T) {
	now := time.Now().UTC()
	first := &RequestError{Status: 404}
	hour := &RequestError{Status: 429, Headers: http.Header{"Retry-After": {"3600"}}}
	later := &RequestError{Status: 429, Headers: http.Header{"Retry-After": {"7200"}}}
	err := fmt.Errorf("wrapped: %w", errors.Join(first, hour, errors.Join(later, first)))
	if at := OrgRetryAt(err, now); !at.Equal(now.Add(2 * time.Hour)) {
		t.Fatal(at)
	}
}

func TestPublic403RecognizesOnlySecondaryLimit(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		message string
		limited bool
	}{{`{"message":"Resource not accessible"}`, false}, {`{"message":"You have exceeded a secondary rate limit. redacted fixture"}`, true}} {
		r := publicOrgReply(tc.message, "")
		r.StatusCode = 403
		r.Header.Set("X-RateLimit-Remaining", "3000")
		r.Header.Set("X-RateLimit-Reset", fmt.Sprint(now.Add(time.Hour).Unix()))
		_, e := publicOrgResponse(r)
		at := OrgRetryAt(e, now)
		var denied *RequestError
		if !errors.As(e, &denied) || denied.Body != "" || strings.Contains(fmt.Sprintf("%v %#v", e, denied), "redacted fixture") {
			t.Fatal("provider prose escaped")
		}
		if tc.limited && !at.Equal(now.Add(time.Minute)) || !tc.limited && !at.IsZero() || strings.Contains(fmt.Sprint(e), tc.message) {
			t.Fatal("incorrect secondary-limit handling", at, e)
		}
	}
}
func TestGraphQLShortResetSurvivesNestedProbe(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	h := http.Header{}
	h.Set("X-RateLimit-Remaining", "0")
	h.Set("X-RateLimit-Reset", fmt.Sprint(now.Add(20*time.Second).Unix()))
	err := orgGraphQLThrottle(h)
	for _, e := range []error{err, orgActorRequestError(fmt.Errorf("nested: %w", err))} {
		if !IsRateLimited(e) || !OrgRetryAt(e, now).Equal(now.Add(20*time.Second)) {
			t.Fatal("lost actual short reset", OrgRetryAt(e, now), e)
		}
	}
}
