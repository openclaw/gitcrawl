package github

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestOctopoolAcquisitionStopsAtGuardedRelay(t *testing.T) {
	for _, test := range []struct {
		name, code, body string
		status           int
	}{
		{"old worker", "acquisition_route_unavailable", "private-message-canary", 404},
		{"missing pool", "pool_not_found", `{"error":{"code":"pool_not_found","message":"private-message-canary"}}`, 404},
		{"reserve", "acquisition_quota_reserve", `{"error":{"code":"acquisition_quota_reserve","message":"private-message-canary","details":{"resource":%q,"reset_at":2000000000}}}`, 429},
		{"unknown quota", "acquisition_quota_unavailable", `{"error":{"code":"acquisition_quota_unavailable","message":"private-message-canary"}}`, 503},
		{"redirect", "acquisition_rejected", "private-message-canary", 302},
		{"unknown code", "acquisition_rejected", `{"error":{"code":"private-message-canary"}}`, 429},
	} {
		for _, resource := range []string{"core", "graphql"} {
			t.Run(test.name+"/"+resource, func(t *testing.T) {
				var requests atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					if r.Method != http.MethodPost || r.URL.Path != "/v1/github/acquisition-request" || r.Header.Get("Authorization") != "Bearer fixture-caller" {
						t.Error("request escaped the guarded relay or lost its caller credential")
					}
					w.Header().Set("Location", "/v1/github/request")
					w.WriteHeader(test.status)
					body := test.body
					if test.code == "acquisition_quota_reserve" {
						body = fmt.Sprintf(body, resource)
					}
					_, _ = io.WriteString(w, body)
				}))
				defer server.Close()
				client, err := NewOctopoolAcquisition(server.URL, "fixture", "fixture-caller", "fixture/repo")
				if err != nil {
					t.Fatal(err)
				}
				if resource == "core" {
					_, err = client.Client.GetRepo(context.Background(), "fixture", "repo", nil)
				} else {
					_, err = client.ReadCommitHead(context.Background(), nil)
				}
				cause := RequestFailureEvidence(err)
				if err == nil || cause["code"] != test.code || cause["http_status"] != test.status || requests.Load() != 1 {
					t.Fatalf("guarded read: err=%v cause=%v requests=%d", err, cause, requests.Load())
				}
				if test.code == "acquisition_quota_reserve" {
					quota, _ := cause["quota"].(map[string]any)
					if quota["resource"] != resource || quota["reset_at"] != "2033-05-18T03:33:20Z" {
						t.Fatalf("reserve observation missing: %v", quota)
					}
				}
				diagnostic, _ := json.Marshal(cause)
				for _, marker := range []string{"private-message-canary", "fixture-caller"} {
					if strings.Contains(err.Error(), marker) || strings.Contains(string(diagnostic), marker) {
						t.Fatal("guarded relay diagnostics exposed private details")
					}
				}
			})
		}
	}
}

func TestOctopoolAcquisitionRequiresUncachedAppReceipt(t *testing.T) {
	for _, test := range []struct{ kind, cache, routeKind, wantError string }{
		{"github_app", "bypass", "repo_view", ""},
		{"github_app", "hit", "repo_view", "not an uncached GitHub App read"},
		{"pat", "bypass", "repo_view", "not an uncached GitHub App read"},
		{"github_app", "bypass", "issue_view", "does not match the requested REST route"},
		{"github_app", "bypass", "", "does not match the requested REST route"},
	} {
		t.Run(test.kind+"/"+test.cache+"/"+test.routeKind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/github/acquisition-request" {
					t.Error("unexpected relay endpoint")
				}
				if r.Header.Get("Authorization") != "Bearer fixture-caller" {
					t.Error("guarded read lacked caller credential")
				}
				fmt.Fprintf(w, `{"status":200,"body":{"id":9007199254740993},"body_encoding":"json","identity":{"kind":%q},"relay":{"cache":%q,"route_kind":%q}}`, test.kind, test.cache, test.routeKind)
			}))
			defer server.Close()
			client, err := NewOctopoolAcquisition(server.URL, "fixture", "fixture-caller", "fixture/repo")
			if err != nil {
				t.Fatal(err)
			}
			repo, err := client.Client.GetRepo(context.Background(), "fixture", "repo", nil)
			if test.wantError == "" {
				if err != nil || repo["id"] != json.Number("9007199254740993") {
					t.Fatalf("could not accept guarded repository read: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("repurposed receipt was not rejected: %v", err)
			}
		})
	}
}

func TestOctopoolRelayRejectionOnlyExposesKnown424Reason(t *testing.T) {
	const generic = "Octopool relay rejected the request; no direct GitHub fallback"
	const known = `{"error":{"code":"fallback_local","message":"private-message-canary","request_id":"private-request-canary","details":{"reason":"identities_cooling_down","private":"private-details-canary"}}}`
	for _, test := range []struct {
		name, body, want string
		status           int
	}{
		{"known", known, generic + " (fallback_local: identities_cooling_down)", 424},
		{"exact limit", known + strings.Repeat(" ", (16<<10)-len(known)), generic + " (fallback_local: identities_cooling_down)", 424},
		{"over limit", known + strings.Repeat(" ", (16<<10)+1-len(known)), generic, 424},
		{"other status", known, generic, 403},
		{"unknown code", `{"error":{"code":"private-code-canary","details":{"reason":"identities_cooling_down"}}}`, generic, 424},
		{"unknown reason", `{"error":{"code":"fallback_local","details":{"reason":"private-reason-canary"}}}`, generic, 424},
		{"wrong type", `{"error":{"code":"fallback_local","details":{"reason":{"secret":"private-canary"}}}}`, generic, 424},
		{"malformed", `{"error":{"code":"fallback_local"`, generic, 424},
		{"trailing data", known + `{"secret":"private-canary"}`, generic, 424},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "17")
				w.Header().Set("X-RateLimit-Remaining", "3")
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			client, err := NewOctopool(server.URL, "fixture", "private-token-canary", "fixture/repo")
			if err != nil {
				t.Fatal(err)
			}
			request, _ := http.NewRequest(http.MethodGet, "https://api.github.com/repos/fixture/repo", nil)
			response, err := client.httpClient.Transport.RoundTrip(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil || string(body) != test.want {
				t.Fatalf("unexpected rejection body: %q, %v", body, err)
			}
			if response.StatusCode != test.status || response.Header.Get("Retry-After") != "17" || response.Header.Get("X-RateLimit-Remaining") != "3" {
				t.Fatal("relay status or retry headers changed")
			}
			conversations, err := NewOctopoolConversations(server.URL, "fixture", "private-token-canary", "fixture/repo")
			if err != nil {
				t.Fatal(err)
			}
			_, err = conversations.requestConversations(context.Background(), "query { viewer { login } }", nil, nil)
			want := fmt.Sprintf("Octopool GraphQL relay status %d: %s", test.status, test.want)
			if err == nil || err.Error() != want {
				t.Fatalf("GraphQL rejection = %v, want %q", err, want)
			}

		})
	}
}
