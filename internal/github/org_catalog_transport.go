package github

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type orgCatalogStepKey struct{}

func catalogStep(ctx context.Context, stage string, pass, page int) context.Context {
	return context.WithValue(ctx, orgCatalogStepKey{}, OrgCatalogObservation{Stage: stage, Pass: pass, Page: page})
}

// Only the invocation's pinned client is decorated. Both inventories still
// use native quota admission; the nested probe inherits its page coordinates.
func (r *orgWatchReader) bindCatalogTransport() {
	h := *r.client.httpClient
	tr := h.Transport
	if tr == nil {
		tr = http.DefaultTransport
	}
	h.Transport = orgCatalogTransport{base: tr, freshIDs: map[string]struct{}{}}
	h.Jar = nil
	r.client.httpClient = &h
}

type orgCatalogTransport struct {
	base     http.RoundTripper
	freshIDs map[string]struct{}
}

func (t orgCatalogTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Cache-Control", "no-cache")
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	preflight := req.URL.Path == "/rate_limit"
	o, _ := req.Context().Value(orgCatalogStepKey{}).(OrgCatalogObservation)
	o.QuotaPreflight = preflight
	o = catalogResponseObservation(o, resp)
	if cb, _ := req.Context().Value(orgCatalogObserverKey{}).(func(OrgCatalogObservation)); cb != nil {
		cb(o)
	}
	// The native JSON layer accepts 2xx in general. A non-authoritative
	// or partial success is not a valid quota probe or catalog response.
	if resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, errOrgPage
	}
	if resp.StatusCode == http.StatusOK {
		if err := catalogSuccessLimit(resp.Header); err != nil {
			resp.Body.Close()
			return nil, err
		}
		// A successful envelope cannot supply membership or a quota preflight from
		// explicit cache, old/unknown server time, or a replayed provider response.
		_, replay := t.freshIDs[o.RequestID]
		now := time.Now()
		if o.SuspectCache || o.Date.IsZero() || now.Sub(o.Date) > 15*time.Second || o.Date.After(now.Add(5*time.Second)) || o.RequestID == "" || replay || len(t.freshIDs) >= 4096 {
			resp.Body.Close()
			return nil, errOrgPage
		}
		t.freshIDs[o.RequestID] = struct{}{}
	}

	return resp, nil
}

// GitHub's colon-separated hexadecimal request ID is the only provider string
// copied. Do not export arbitrary header values disguised as an identifier.
var catalogRequestID = regexp.MustCompile(`(?i)^[0-9a-f]{1,16}(:[0-9a-f]{1,16}){4}$`)

func catalogResponseObservation(o OrgCatalogObservation, resp *http.Response) OrgCatalogObservation {
	h := resp.Header
	value := func(key string) string {
		if v := h.Values(key); len(v) == 1 {
			return strings.TrimSpace(v[0])
		}
		return ""
	}
	number := func(key string) *int {
		v := value(key)
		if v == "" || strings.Trim(v, "0123456789") != "" {
			return nil
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil
		}
		return &n
	}
	o.Status = resp.StatusCode
	if value("X-RateLimit-Resource") == "core" {
		o.Resource = "core"
	}
	ages := h.Values("Age")
	o.SuspectCache = len(ages) > 1 || len(ages) == 1 && strings.TrimSpace(ages[0]) != "0" || strings.Contains(strings.ToUpper(strings.Join(h.Values("X-Cache"), ",")), "HIT")
	o.Date, _ = http.ParseTime(value("Date"))
	o.Remaining, o.Limit, o.Used = number("X-RateLimit-Remaining"), number("X-RateLimit-Limit"), number("X-RateLimit-Used")
	if ts := number("X-RateLimit-Reset"); ts != nil && *ts > 0 && int64(*ts) <= 253402300799 {
		o.ResetAt = time.Unix(int64(*ts), 0).UTC()
	}
	if id := value("X-GitHub-Request-Id"); catalogRequestID.MatchString(id) {
		o.RequestID = id
	}
	if v := value("Retry-After"); v != "" {
		o.RetryAfter = orgSchedulingHeaders(http.Header{"Retry-After": {v}}).Get("Retry-After")
	}
	return o
}

func catalogSuccessLimit(h http.Header) error {
	if h.Get("Retry-After") == "" && h.Get("X-RateLimit-Remaining") != "0" {
		return nil
	}
	safe := orgSchedulingHeaders(h)
	if safe.Get("Retry-After") == "" && safe.Get("X-RateLimit-Reset") == "" {
		safe.Set("Retry-After", "60")
	}
	return &RequestError{Method: http.MethodGet, URL: "[organization watch]", Status: http.StatusTooManyRequests, Headers: safe}
}

func (r *orgWatchReader) catalogPage(ctx context.Context, path string) ([]json.RawMessage, http.Header, error) {
	var raw json.RawMessage
	h, err := r.read(ctx, path, &raw)
	if err != nil {
		return nil, nil, err
	}
	rows, err := decodePublicOrgPage(raw)
	return rows, h, err
}
