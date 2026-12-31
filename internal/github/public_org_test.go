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
)

type publicOrgTransport func(*http.Request) (*http.Response, error)

func (f publicOrgTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func publicOrgFixture(id int) string {
	return fmt.Sprintf(`{"id":%d,"node_id":"R_%d","name":"r%d","full_name":"openclaw/r%d","owner":{"type":"Organization","login":"openclaw","id":42},"private":false,"visibility":"public"}`, id, id, id, id)
}
func publicOrgReply(body string, link string) *http.Response {
	h := make(http.Header)
	if link != "" {
		h.Set("Link", link)
	}
	return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}
}

const publicOrgLink = `<https://api.github.com/organizations/42/repos?direction=asc&page=2&per_page=100&sort=full_name&type=public>; rel="next"`

func TestPublicOrgCensusAnonymousStablePages(t *testing.T) {
	calls := 0
	rows, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(r *http.Request) (*http.Response, error) {
		page := strconv.Itoa(calls%2 + 1)
		calls++
		if calls > 4 || r.Method != "GET" || r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.URL.Path != "/orgs/openclaw/repos" || r.URL.User != nil || r.URL.RawQuery != "direction=asc&page="+page+"&per_page=100&sort=full_name&type=public" {
			t.Fatal("unexpected destination")
		}
		for k := range r.Header {
			if k != "User-Agent" && k != "X-Github-Api-Version" && k != "Accept" {
				t.Fatalf("unexpected header %q", k)
			}
		}
		if page == "1" {
			return publicOrgReply("["+publicOrgFixture(1)+"]", publicOrgLink), nil
		}
		return publicOrgReply("["+publicOrgFixture(2)+"]", ""), nil
	}))
	if err != nil || calls != 4 || len(rows) != 2 || rows[1] != (OrgRepository{ID: 2, NodeID: "R_2", FullName: "openclaw/r2"}) {
		t.Fatalf("rows=%v calls=%d err=%v", rows, calls, err)
	}
}

func TestPublicOrgCensusFailClosed(t *testing.T) {
	a, b := publicOrgFixture(1), publicOrgFixture(2)
	for name, row := range map[string]string{
		"private": strings.Replace(a, `"private":false`, `"private":true`, 1), "missing-private": strings.Replace(a, `"private":false,`, "", 1), "internal": strings.Replace(a, `"public"`, `"internal"`, 1), "missing-id": strings.Replace(a, `"id":1`, `"id":0`, 1), "missing-node": strings.Replace(a, `"R_1"`, `""`, 1), "owner": strings.Replace(a, `"login":"openclaw"`, `"login":"OpenClaw"`, 1), "org-type": strings.Replace(a, `"Organization"`, `"User"`, 1), "name": strings.Replace(a, `"name":"r1"`, `"name":"r2"`, 1), "fullname": strings.Replace(a, `openclaw/r1`, `other/r1`, 1), "duplicate-field": strings.Replace(a, `"private":false`, `"private":true,"private":false`, 1), "duplicate-id": a + "," + strings.Replace(b, `"id":2`, `"id":1`, 1), "duplicate-node": a + "," + strings.Replace(b, "R_2", "R_1", 1), "duplicate-name": a + "," + strings.ReplaceAll(b, "r2", "R1"), "owner-id": a + "," + strings.Replace(b, `"id":42`, `"id":41`, 1)} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			got, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(*http.Request) (*http.Response, error) { calls++; return publicOrgReply("["+row+"]", ""), nil }))
			if got != nil || err == nil || calls != 1 {
				t.Fatalf("got=%v calls=%d err=%v", got, calls, err)
			}
		})
	}
}

func TestPublicOrgCensusRejectsUnstableAndBadLinks(t *testing.T) {
	a := "[" + publicOrgFixture(1) + "]"
	for name, link := range map[string]string{"host": strings.Replace(publicOrgLink, "api.github.com", "elsewhere.invalid", 1), "credential": strings.Replace(publicOrgLink, "api.github.com", "secret@api.github.com", 1), "id": strings.Replace(publicOrgLink, "/42/", "/41/", 1), "query": strings.Replace(publicOrgLink, "public", "all", 1), "hop": strings.Replace(publicOrgLink, "page=2", "page=3", 1), "limit": strings.Replace(publicOrgLink, "page=2", "page=101", 1), "duplicate": publicOrgLink + "," + publicOrgLink, "malformed": "invalid"} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			got, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(*http.Request) (*http.Response, error) { calls++; return publicOrgReply(a, link), nil }))
			if err == nil || got != nil || calls != 1 {
				t.Fatalf("got=%v calls=%d err=%v", got, calls, err)
			}
		})
	}
	for name, link := range map[string]string{"membership-changed": "", "advertised-empty-page": publicOrgLink} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			got, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(*http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return publicOrgReply(a, link), nil
				}
				return publicOrgReply("[]", ""), nil
			}))
			if got != nil || err == nil || calls != 2 {
				t.Fatalf("got=%v calls=%d err=%v", got, calls, err)
			}
		})
	}
}

func TestPublicOrgCensusRateLimitAndRedirect(t *testing.T) {
	for _, status := range []int{200, 302, 403, 429} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			calls := 0
			got, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(*http.Request) (*http.Response, error) {
				calls++
				r := publicOrgReply("secret-body", "")
				r.StatusCode = status
				r.Header.Set("Location", "https://elsewhere.invalid/secret")
				if status != 302 {
					r.Header.Set("Retry-After", "90")
					r.Header.Set("X-RateLimit-Remaining", "0")
				}
				return r, nil
			}))
			var req *RequestError
			if got != nil || calls != 1 || !errors.As(err, &req) || strings.Contains(err.Error(), "secret") {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
			if status != 302 && req.Headers.Get("Retry-After") != "90" {
				t.Fatal("lost retry evidence")
			}
		})
	}
	client := New(Options{BaseURL: "https://elsewhere.invalid", TokenProvider: func(context.Context) (string, error) { t.Fatal("credential accessed"); return "", nil }})
	if _, err := client.PublicOrgCensus(t.Context(), "openclaw"); err == nil {
		t.Fatal("foreign client accepted")
	}
}

func TestPublicOrgCensusVerifiesFullTerminalPage(t *testing.T) {
	rows := make([]string, 100)
	for i := range rows {
		rows[i] = publicOrgFixture(i + 1)
	}
	full := "[" + strings.Join(rows, ",") + "]"
	for _, terminal := range []string{"[]", "[" + publicOrgFixture(101) + "]"} {
		calls := 0
		got, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			switch r.URL.Query().Get("page") {
			case "1":
				return publicOrgReply(full, ""), nil
			case "2":
				return publicOrgReply(terminal, ""), nil
			default:
				t.Fatal("unbounded probe")
				return nil, nil
			}
		}))
		if terminal == "[]" {
			if err != nil || len(got) != 100 || calls != 4 {
				t.Fatalf("calls=%d len=%d err=%v", calls, len(got), err)
			}
		} else if got != nil || err == nil || calls != 2 {
			t.Fatalf("missing link accepted: %v", err)
		}
	}
}

func TestPublicOrgCensusTerminalProbeLastLink(t *testing.T) {
	rows := make([]string, 100)
	for i := range rows {
		rows[i] = publicOrgFixture(i + 1)
	}
	full := "[" + strings.Join(rows, ",") + "]"
	first := strings.Replace(publicOrgLink, "page=2", "page=1", 1)
	back := strings.Replace(first, `rel="next"`, `rel="prev"`, 1)
	last := strings.Replace(first, `rel="next"`, `rel="last"`, 1)
	for _, tc := range []struct {
		name, link string
		ok         bool
	}{
		{"previous page is last", back + ", " + last + ", " + strings.Replace(first, `rel="next"`, `rel="first"`, 1), true},
		{"probe cannot be last", strings.Replace(last, "page=1", "page=2", 1), false},
		{"no next page after probe", strings.Replace(publicOrgLink, "page=2", "page=3", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			got, err := publicOrgCensus(t.Context(), "openclaw", publicOrgTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Query().Get("page") == "1" {
					return publicOrgReply(full, ""), nil
				}
				return publicOrgReply("[]", tc.link), nil
			}))
			if tc.ok {
				if err != nil || calls != 4 || len(got) != 100 {
					t.Fatalf("calls=%d len=%d err=%v", calls, len(got), err)
				}
			} else if got != nil || err == nil || calls != 2 {
				t.Fatalf("accepted inconsistent pagination: calls=%d err=%v", calls, err)
			}
		})
	}
}
