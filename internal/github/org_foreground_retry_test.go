package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func orgRetryFixtureResponse(r *http.Request, status int, body string, h http.Header) *http.Response {
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}
}

func assertOrgRetryReceipt(t *testing.T, err error, status int, now, deadline time.Time) {
	t.Helper()
	var req *RequestError
	if !errors.As(err, &req) || req.Status != status || req.URL != "[organization watch]" || req.Body != "" || len(req.Headers) != 1 || req.Headers.Get("Retry-After") == "" || strings.Contains(fmt.Sprintf("%#v", req), orgSecret) {
		t.Fatalf("did not preserve a sanitized HTTP %d response: %v", status, err)
	}
	if got := OrgRetryAt(err, now); !got.Equal(deadline) {
		t.Fatalf("got not-before %v, want %v", got, deadline)
	}
}

func TestOrgPinnedReadsReturnProviderDelayWithoutRetrying(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	deadline := now.Add(3 * time.Hour)
	for _, op := range []string{"census", "metadata", "primary confirmation"} {
		for _, preflight := range []bool{true, false} {
			for _, retry := range []string{"10800", deadline.Format(http.TimeFormat)} {
				t.Run(fmt.Sprintf("%s/preflight=%v/%s", op, preflight, retry), func(t *testing.T) {
					var paths []string
					c := New(Options{RateLimitReserve: 1, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
						paths = append(paths, r.URL.Path)
						if r.URL.Path == "/rate_limit" && !preflight {
							return orgRetryFixtureResponse(r, 200, fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":5000,"reset":%d}}}`, deadline.Unix()), nil), nil
						}
						return orgRetryFixtureResponse(r, 403, orgSecret, http.Header{"Retry-After": {retry}, "Location": {orgSecret}, "X-Ratelimit-Reset": {"1" + orgSecret}}), nil
					})}})
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					var err error
					path := "/repos/Example/demo"
					switch op {
					case "census":
						path = "/installation/repositories"
						_, err = c.OrgCensus(ctx, "Example")
					case "metadata":
						err = c.ConfirmOrgRepository(ctx, orgExpected)
					default:
						err = c.ConfirmOrgPrimary(ctx, orgExpected)
					}
					want := []string{"/rate_limit"}
					if !preflight {
						want = append(want, path)
					}
					if ctx.Err() != nil || !reflect.DeepEqual(paths, want) || !IsRateLimited(err) {
						t.Fatalf("ctx=%v, paths=%v, err=%v", ctx.Err(), paths, err)
					}
					assertOrgRetryReceipt(t, err, 403, now, deadline)
				})
			}
		}
	}
}

func TestOrgExpansionHistoryReturnsProviderDelayWithoutSleeping(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	deadline := now.Add(2 * time.Hour)
	for _, retry := range []string{"7200", deadline.Format(http.TimeFormat)} {
		for _, quota := range []bool{true, false} {
			t.Run(fmt.Sprintf("quota=%v/%s", quota, retry), func(t *testing.T) {
				var calls int
				c := New(Options{Token: "ghs_fixture", HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					if r.URL.Path != "/graphql" {
						t.Fatalf("unexpected %q", r.URL.Path)
					}
					if !quota && calls == 1 {
						return orgRetryFixtureResponse(r, 200, `{"data":{"rateLimit":{"cost":1,"remaining":19000,"limit":20000,"resetAt":"2099-01-01T00:00:00Z"}}}`, nil), nil
					}
					return orgRetryFixtureResponse(r, 503, orgSecret, http.Header{"Retry-After": {retry}, "Location": {orgSecret}, "X-Ratelimit-Remaining": {orgSecret}}), nil
				})}}).OrgExpansionClient()
				h := historySession{client: c, remaining: 20000, retrySleep: func(context.Context, time.Duration) error {
					t.Fatal("expansion slept instead of returning provider deadline")
					return nil
				}}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				var err error
				want := 2
				if quota {
					_, err = h.quota(ctx)
					want = 1
				} else {
					_, err = h.request(WithOrgRepository(ctx, orgExpected), "query { viewer { id } }", nil, 1)
				}
				if ctx.Err() != nil || calls != want {
					t.Fatalf("ctx=%v calls=%d err=%v", ctx.Err(), calls, err)
				}
				assertOrgRetryReceipt(t, err, 503, now, deadline)
			})
		}
	}
}

func TestOrgSchedulingHeadersRejectMixedOrMalformedValues(t *testing.T) {
	for _, bad := range []string{"9999999999999999999999999999999" + orgSecret, "+7200", "-7200", "1.5", "Wed, 21 Oct 2099 07:28:00 GMT\r\n" + orgSecret} {
		h := http.Header{}
		for _, key := range []string{"Retry-After", "X-RateLimit-Reset", "X-RateLimit-Remaining", "X-Private"} {
			h.Set(key, bad)
		}
		if got := orgSchedulingHeaders(h); len(got) != 0 {
			t.Fatalf("unexpected scheduling headers: %v", got)
		}
	}
	if got := orgSchedulingHeaders(http.Header{"Retry-After": {"9999999999999999999999999999999"}}).Get("Retry-After"); got != "18446744073709551615" {
		t.Fatalf("overflow wrapped or lost: %s", got)
	}
}
