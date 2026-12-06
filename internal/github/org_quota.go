package github

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// OrgExpansionClient derives a dispatch-guarded client without changing the
// flagship's quota policy. Reuse it across expansion pages; its own reserve
// tracks the observed GraphQL window. Credentials, transport and synchronous
// observer remain the owner's, including installation token rotation.
func (c *Client) OrgExpansionClient() *Client {
	if c.orgExpansion {
		return c
	}
	expansion := *c
	floor := 1
	if c.reserve != nil {
		floor = max(floor, c.reserve.reserve)
	}
	expansion.reserve = newRateLimitReserve(floor, nil)
	expansion.reserve.orgHalfWindow = true
	expansion.graphQLQuotaGuard = true
	expansion.orgBalance = new(orgObservedBalance)
	expansion.orgExpansion = true
	return &expansion
}

// Do not wrap the upstream error: credential failures, raw response headers,
// URLs and GraphQL error prose may contain non-public information. Rebuild
// only the scheduling evidence, including errors raised by a nested probe.
func orgActorRequestError(err error) error {
	var reserve *RateLimitReserveError
	if errors.As(err, &reserve) {
		q := reserve.RateLimit
		return &RateLimitReserveError{Reserve: reserve.Reserve, RateLimit: RateLimitSnapshot{Resource: "graphql", Limit: q.Limit, Remaining: q.Remaining, ResetAt: q.ResetAt.UTC()}}
	}
	var req *RequestError
	if errors.As(err, &req) {
		safe := &RequestError{Method: http.MethodPost, URL: "[organization actors]", Status: req.Status, Headers: orgSchedulingHeaders(req.Headers)}
		if IsRateLimited(req) && !IsRateLimited(safe) {
			safe.Body = "secondary rate limit"
		}
		return safe
	}
	if IsRateLimited(err) {
		return errOrgGraphQLRateLimited
	}
	return errors.New("organization actor request failed")
}

// OrgRetryAt returns a durable not-before date, not the capped sleep used for
// a foreground retry. Non-throttling failures carry no scheduling advice.
func OrgRetryAt(err error, now time.Time) time.Time {
	if v, ok := err.(*finiteProviderRetry); ok {
		return v.until
	}
	if err == nil {
		return time.Time{}
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var latest time.Time
		for _, child := range joined.Unwrap() {
			if at := OrgRetryAt(child, now); at.After(latest) {
				latest = at
			}
		}
		return latest
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		at := OrgRetryAt(wrapped.Unwrap(), now)
		if at.IsZero() && IsRateLimited(err) {
			return now.UTC().Add(time.Minute)
		}
		return at
	}
	var reserve *RateLimitReserveError
	if errors.As(err, &reserve) {
		if reserve.RateLimit.ResetAt.After(now) {
			return reserve.RateLimit.ResetAt.UTC()
		}
		return now.UTC().Add(time.Minute)
	}
	if err == errOrgGraphQLRateLimited {
		return now.UTC().Add(time.Minute)
	}
	var req *RequestError
	if !errors.As(err, &req) {
		return time.Time{}
	}
	retry := strings.TrimSpace(req.Headers.Get("Retry-After"))
	if req.Status != http.StatusTooManyRequests && retry == "" && (req.Status != http.StatusForbidden || (req.Headers.Get("X-RateLimit-Remaining") != "0" && !IsRateLimited(req))) {
		return time.Time{}
	}
	var at time.Time
	// Clamp only to the last persistable RFC3339 instant, not a retry cap or
	// time.Duration's ~292-year range. Never wrap an excessive delay to now.
	last := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	if seconds, e := strconv.ParseInt(retry, 10, 64); (e == nil || errors.Is(e, strconv.ErrRange)) && seconds >= 0 {
		if seconds >= last.Unix()-now.Unix() {
			at = last
		} else {
			at = time.Unix(now.Unix()+seconds, int64(now.Nanosecond())).UTC()
		}
	} else if date, e := http.ParseTime(retry); e == nil {
		at = date.UTC()
	}
	// A primary exhaustion window must also elapse. With no Retry-After,
	// GitHub's reset timestamp alone is useful evidence on a 403/429.
	if at.IsZero() || req.Headers.Get("X-RateLimit-Remaining") == "0" {
		if reset, e := strconv.ParseInt(req.Headers.Get("X-RateLimit-Reset"), 10, 64); (e == nil || errors.Is(e, strconv.ErrRange)) && reset >= 0 {
			date := time.Unix(min(reset, last.Unix()), 0).UTC()
			if date.After(at) {
				at = date
			}
		}
	}
	if !at.After(now) {
		return now.UTC().Add(time.Minute)
	}
	return at
}

// GitHub reports GraphQL throttling inside successful HTTP responses. Keep
// only the scheduling evidence, never the partial data or provider message.
func orgGraphQLThrottle(h http.Header) error {
	return &RequestError{Method: http.MethodPost, Status: http.StatusTooManyRequests, URL: "[organization watch]", Headers: orgSchedulingHeaders(h)}
}
