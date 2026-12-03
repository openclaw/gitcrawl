package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

// All requests go through the actual native reader/admission path. Only the
// final network hop is replaced. Unexpected requests never reach a provider.
type catalogFixture struct {
	t            *testing.T
	paths        []string
	tokens       int
	observations []OrgCatalogObservation
	reply        func(*http.Request, int) orgResponse
}

func (f *catalogFixture) context() context.Context {
	return WithOrgCatalogObservation(WithOrgID(f.t.Context(), 42), func(o OrgCatalogObservation) { f.observations = append(f.observations, o) })
}

func (f *catalogFixture) client() *Client {
	return New(Options{Token: "ghp_never", TokenProvider: func(context.Context) (string, error) { f.tokens++; return fmt.Sprintf("ghs_pin%d", f.tokens), nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "api.github.com" || req.URL.Scheme != "https" || req.Method != "GET" || req.Header.Get("Authorization") != "Bearer ghs_pin1" || req.Header.Get("Cache-Control") != "no-cache" || req.Header.Get("Cookie") != "" {
			f.t.Fatal("unauthorized request")
		}
		f.paths = append(f.paths, req.URL.RequestURI())
		reply := f.reply(req, len(f.paths))
		if reply.headers == nil {
			reply.headers = make(http.Header)
		}
		if reply.status == 0 {
			reply.status = 200
		}
		if reply.status == 200 {
			if len(reply.headers.Values("Date")) == 0 {
				reply.headers.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			}
			if len(reply.headers.Values("X-GitHub-Request-Id")) == 0 {
				reply.headers.Set("X-GitHub-Request-Id", fmt.Sprintf("E0:AF:43:0:%X", len(f.paths)))
			}
		}
		if req.URL.Path == "/rate_limit" && reply.body == "" {
			reply.body = fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":4500,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
		}
		return &http.Response{StatusCode: reply.status, Header: reply.headers, Body: io.NopCloser(strings.NewReader(reply.body)), Request: req}, nil
	})}})
}

func TestOrgCatalogIndependentCompleteReads(t *testing.T) {
	const i1 = "/installation/repositories?per_page=100&page=1"
	const i2 = "/installation/repositories?per_page=100&page=2"
	const p1 = "/orgs/openclaw/repos?direction=asc&page=1&per_page=100&sort=full_name&type=public"
	const p2 = "/orgs/openclaw/repos?direction=asc&page=2&per_page=100&sort=full_name&type=public"
	private := strings.NewReplacer(`"private":false`, `"private":true`, `"visibility":"public"`, `"visibility":"private"`).Replace(publicOrgFixture(3))
	want := []string{i1, i2, p1, p2, p1, p2}
	now := time.Now().UTC().Truncate(time.Second)
	f := catalogFixture{t: t, reply: func(r *http.Request, n int) orgResponse {
		reply := orgResponse{headers: make(http.Header)}
		reply.headers.Set("Date", now.Format(http.TimeFormat))
		reply.headers.Set("X-RateLimit-Limit", "5000")
		reply.headers.Set("X-RateLimit-Used", "500")
		reply.headers.Set("X-RateLimit-Remaining", "4500")
		reply.headers.Set("X-RateLimit-Reset", fmt.Sprint(now.Add(time.Hour).Unix()))
		reply.headers.Set("X-GitHub-Request-Id", fmt.Sprintf("E0:AF:43:0:%X", n))
		reply.headers.Set("X-Private", orgSecret)
		switch r.URL.RequestURI() {
		case "/rate_limit":
		case i1:
			reply.body = censusPayload(3, publicOrgFixture(1), private)
			reply.headers.Set("Link", `<https://api.github.com`+i2+`>; rel="next"`)
		case i2:
			reply.body = censusPayload(3, publicOrgFixture(4))
		case p1:
			reply.body = "[" + publicOrgFixture(1) + "]"
			reply.headers.Set("Link", publicOrgLink)
		case p2:
			reply.body = "[" + publicOrgFixture(2) + "," + publicOrgFixture(3) + "]"
		default:
			t.Fatal("unexpected path")
		}
		return reply
	}}
	rows, m, installed, public, err := f.client().OrgCandidates(f.context(), "openclaw")
	if err != nil || len(rows) != 2 || rows[0].ID != 1 || rows[1].ID != 2 || !reflect.DeepEqual(m, map[int64]bool{1: true}) || installed != 2 || public != 3 || f.tokens != 1 {
		t.Fatalf("unexpected merge: %v %v %d %d %v", rows, m, installed, public, err)
	}
	if len(f.paths) != 12 || len(f.observations) != 12 {
		t.Fatalf("actual reads=%d observations=%d", len(f.paths), len(f.observations))
	}
	for i, o := range f.observations {
		j := i / 2
		stage, pass := "installation", 0
		if j >= 2 {
			stage, pass = "public_catalog", j/2
		}
		pre := i%2 == 0
		path := want[j]
		if pre {
			path = "/rate_limit"
		}
		if f.paths[i] != path || o.Stage != stage || o.Page != j%2+1 || o.Pass != pass || o.QuotaPreflight != pre || o.Status != 200 || !o.Date.Equal(now) || !o.ResetAt.Equal(now.Add(time.Hour)) || o.Remaining == nil || *o.Remaining != 4500 || o.Limit == nil || *o.Limit != 5000 || o.Used == nil || *o.Used != 500 || o.RequestID != fmt.Sprintf("E0:AF:43:0:%X", i+1) || o.RetryAfter != "" {
			t.Fatalf("response %d: %+v", i, o)
		}
	}
}

func TestOrgCatalogNoRetryOrPartialResults(t *testing.T) {
	for _, tc := range []struct {
		name         string
		stop, status int
		header       http.Header
		reserve      bool
	}{
		{"installation-probe-nonauthoritative", 1, 203, nil, false},
		{"public-page-partial", 4, 206, nil, false},
		{"installation-probe-429", 1, 429, http.Header{"Retry-After": {"90"}}, false},
		{"directory-probe-200-wait", 3, 200, http.Header{"Retry-After": {"90"}}, false},
		{"directory-probe-reserve", 3, 200, nil, true},
		{"directory-probe-429", 3, 429, http.Header{"Retry-After": {"90"}}, false},
		{"directory-200-exhausted", 4, 200, http.Header{"X-Ratelimit-Remaining": {"0"}}, false},
		{"directory-403", 4, 403, http.Header{"Retry-After": {"90"}}, false},
		{"directory-redirect", 4, 302, http.Header{"Location": {"https://api.github.com/repos/" + orgSecret}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := catalogFixture{t: t, reply: func(r *http.Request, n int) orgResponse {
				if n > tc.stop {
					t.Fatal("retried or dispatched after failure")
				}
				if n == tc.stop {
					h := tc.header.Clone()
					if h == nil {
						h = make(http.Header)
					}
					h.Set("X-GitHub-Request-Id", orgSecret)
					h.Set("X-Private", orgSecret)
					body := orgSecret
					if tc.status == 203 || tc.status == 206 {
						now := time.Now().UTC()
						h.Set("Date", now.Format(http.TimeFormat))
						h.Set("X-GitHub-Request-Id", "A:B:C:D:6")
						h.Set("X-RateLimit-Resource", "core")
						h.Set("X-RateLimit-Limit", "5000")
						h.Set("X-RateLimit-Remaining", "4500")
						h.Set("X-RateLimit-Used", "500")
						h.Set("X-RateLimit-Reset", fmt.Sprint(now.Add(time.Hour).Unix()))
						body = `[]`
						if tc.status == 203 {
							body = fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":4500,"reset":%d}}}`, now.Add(time.Hour).Unix())
						}
					}
					if tc.reserve {
						h.Set("X-GitHub-Request-Id", "A:B:C:D:6")
						body = fmt.Sprintf(`{"resources":{"core":{"limit":100,"remaining":50,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
					}
					return orgResponse{status: tc.status, headers: h, body: body}
				}
				if r.URL.Path == "/rate_limit" {
					return orgResponse{}
				}
				return orgResponse{body: censusPayload(0)}
			}}
			rows, m, installed, public, err := f.client().OrgCandidates(f.context(), "openclaw")
			if err == nil || rows != nil || m != nil || installed != 0 || public != 0 || f.tokens != 1 || len(f.paths) != tc.stop || len(f.observations) != tc.stop || strings.Contains(err.Error(), orgSecret) {
				t.Fatalf("unsafe failure: %v", err)
			}
			o := f.observations[tc.stop-1]
			stage := "public_catalog"
			if tc.stop < 3 {
				stage = "installation"
			}
			if o.Stage != stage || o.Status != tc.status || o.QuotaPreflight != (tc.stop%2 == 1) || (!tc.reserve && tc.status != 203 && tc.status != 206 && o.RequestID != "") || o.RetryAfter != tc.header.Get("Retry-After") {
				t.Fatalf("false evidence: %+v", o)
			}
			b, _ := json.Marshal(f.observations)
			if strings.Contains(string(b), orgSecret) {
				t.Fatal("observation leaked header")
			}
			if tc.reserve {
				var stop *RateLimitReserveError
				if !errors.As(err, &stop) || stop.Reserve != 50 {
					t.Fatalf("lost native reserve: %v", err)
				}
			} else if tc.status != 203 && tc.status != 206 && tc.status != 302 && !IsRateLimited(err) {
				t.Fatalf("lost scheduling evidence: %v", err)
			}
		})
	}
}

func TestOrgCatalogRequiresPinnedOwnerAndStablePublicRows(t *testing.T) {
	for _, body := range []string{`[]`, `[` + strings.Replace(publicOrgFixture(1), `"id":42`, `"id":43`, 1) + `]`, `[` + strings.Replace(publicOrgFixture(1), `,"id":42`, ``, 1) + `]`, `[` + strings.Replace(publicOrgFixture(1), `"private":false`, `"private":true`, 1) + `]`} {
		f := catalogFixture{t: t, reply: func(r *http.Request, n int) orgResponse {
			if r.URL.Path == "/rate_limit" {
				return orgResponse{}
			}
			if r.URL.Path == "/installation/repositories" {
				return orgResponse{body: censusPayload(0)}
			}
			if n == 4 {
				return orgResponse{body: "[" + publicOrgFixture(1) + "]"}
			}
			return orgResponse{body: body}
		}}
		c := f.client()
		if _, _, _, _, e := c.OrgCandidates(t.Context(), "openclaw"); e == nil || f.tokens != 0 {
			t.Fatal("missing owner admitted")
		}
		rows, _, _, _, err := c.OrgCandidates(f.context(), "openclaw")
		if err == nil || rows != nil || len(f.paths) != 6 {
			t.Fatal("unstable, nonpublic or unpinned second pass accepted")
		}
	}
}

func TestOrgCatalogObservationRejectsAmbiguousOrUnsafeHeaders(t *testing.T) {
	h := make(http.Header)
	for k, v := range map[string]string{"Date": orgSecret, "X-RateLimit-Remaining": "-1", "X-RateLimit-Limit": "2", "X-RateLimit-Used": orgSecret, "X-RateLimit-Reset": "9999999999999999999999", "X-GitHub-Request-Id": "abc:" + orgSecret, "Retry-After": orgSecret} {
		h.Set(k, v)
	}
	h.Add("X-RateLimit-Limit", "3")
	o := catalogResponseObservation(OrgCatalogObservation{}, &http.Response{StatusCode: 429, Header: h})
	if !reflect.DeepEqual(o, OrgCatalogObservation{Status: 429}) {
		t.Fatalf("projected ambiguous or unsafe headers: %+v", o)
	}
}

func TestOrgCatalogNeverUsesStaleManagedResponse(t *testing.T) {
	for _, observed := range []bool{false, true} {
		for _, step := range []int{1, 2, 4, 6} {
			for _, fault := range []string{"age", "cache", "date", "replay"} {
				if fault == "replay" && step == 1 {
					continue
				}
				t.Run(fmt.Sprintf("observe_%v/step_%d/%s", observed, step, fault), func(t *testing.T) {
					f := catalogFixture{t: t, reply: func(r *http.Request, n int) orgResponse {
						v := orgResponse{headers: make(http.Header)}
						if r.URL.Path == "/installation/repositories" {
							v.body = censusPayload(0)
						} else if r.URL.Path != "/rate_limit" {
							v.body = "[" + publicOrgFixture(1) + "]"
						}
						if n == step {
							switch fault {
							case "age":
								v.headers.Set("Age", "600")
							case "cache":
								v.headers.Set("X-Cache", "HIT")
							case "date":
								v.headers.Set("Date", time.Now().Add(-time.Minute).Format(http.TimeFormat))
							case "replay":
								v.headers.Set("X-GitHub-Request-Id", "E0:AF:43:0:1")
							}
						}
						return v
					}}
					ctx := WithOrgID(t.Context(), 42)
					if observed {
						ctx = f.context()
					}
					rows, _, _, _, e := f.client().OrgCandidates(ctx, "openclaw")
					if e == nil || rows != nil || len(f.paths) != step {
						t.Fatal("stale response authorized", step, rows, e, f.paths)
					}
				})
			}
		}
	}
}
