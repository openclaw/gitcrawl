package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func lifecycleClient(t *testing.T, response func() string) (*OctopoolConversations, *int) {
	t.Helper()
	calls := new(int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*calls++
		var request map[string]any
		if json.NewDecoder(r.Body).Decode(&request) != nil || r.URL.Path != "/v1/github/request" || r.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Error("wrong relay request")
		}
		graphql := historyMap(request["graphql"])
		query := historyString(graphql["query"])
		if request["method"] != "POST" || request["path"] != "/graphql" || request["pool"] != "fixture" || historyMap(request["headers"])["cache-control"] != "max-age=0" ||
			!strings.Contains(query, "repository(owner:$owner,name:$repo)") || !strings.Contains(query, "issueOrPullRequest(number:$number)") ||
			strings.Contains(query, "node(id:") || !strings.Contains(query, "CLOSED_EVENT,REOPENED_EVENT,MERGED_EVENT") || !strings.Contains(query, "closer {") || strings.Contains(query, "comments(") {
			t.Error("wrong lifecycle query or acquisition boundary")
		}
		variables := historyMap(graphql["variables"])
		if variables["owner"] != "fixture" || variables["repo"] != "repo" || variables["number"] != float64(7) {
			t.Error("lifecycle selection escaped its repository and thread number")
		}
		fmt.Fprint(w, response())
	}))
	t.Cleanup(server.Close)
	client, err := NewOctopoolConversations(server.URL, "fixture", "fixture-token", "fixture/repo")
	if err != nil {
		t.Fatal(err)
	}
	return client, calls
}

func lifecycleEnvelope(events, page string) string {
	return `{"status":200,"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"miss"},"identity":{"kind":"github_app"},"body":{"data":{"repository":{"nameWithOwner":"fixture/repo","issueOrPullRequest":{"id":"PR-node","__typename":"PullRequest","number":7,"repository":{"nameWithOwner":"fixture/repo"},"timelineItems":{"nodes":` + events + `,"pageInfo":` + page + `}}}}}}`
}

func lifecycleQuery() LifecycleQuery {
	return LifecycleQuery{NodeID: "PR-node", Kind: "pull_request", Number: 7, Since: time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC)}
}

func TestOctopoolLifecyclePreservesRawEventsAndCursor(t *testing.T) {
	raw := `{"__typename": "ClosedEvent", "id":"close-1", "createdAt":"2026-09-08T01:00:00Z", "actor":null, "futureField":"λ\u0000"}`
	client, calls := lifecycleClient(t, func() string {
		return lifecycleEnvelope("["+raw+"]", `{"hasNextPage":true,"endCursor":"next-page"}`)
	})
	page, err := client.ReadLifecycle(context.Background(), lifecycleQuery(), nil)
	if err != nil || page.Terminal || page.NextCursor != "next-page" || len(page.Events) != 1 || string(page.Events[0]) != raw || *calls != 1 {
		t.Fatalf("raw lifecycle page changed: %#v %v", page, err)
	}
	if client.metadata != nil || len(client.issues) != 0 || len(client.conversations) != 0 {
		t.Fatal("lifecycle page mutated local conversation inventory")
	}
}

func TestOctopoolLifecycleRejectsIncompletePage(t *testing.T) {
	base := lifecycleEnvelope(`[{"__typename":"MergedEvent","id":"merge-1","createdAt":"2026-09-08T02:00:00Z","actor":null,"commit":null}]`, `{"hasNextPage":true,"endCursor":"next-page"}`)
	for _, mode := range []string{"parent", "root-repository", "repository", "kind", "number", "cursor", "empty", "event-kind", "event-id", "event-time", "old-event", "duplicate", "errors", "stale"} {
		t.Run(mode, func(t *testing.T) {
			body := base
			switch mode {
			case "parent":
				body = strings.Replace(body, `"id":"PR-node"`, `"id":"other"`, 1)
			case "root-repository":
				body = strings.Replace(body, `"repository":{"nameWithOwner":"fixture/repo","issueOrPullRequest"`, `"repository":{"nameWithOwner":"other/repo","issueOrPullRequest"`, 1)
			case "repository":
				body = strings.Replace(body, `"repository":{"nameWithOwner":"fixture/repo"},"timelineItems"`, `"repository":{"nameWithOwner":"other/repo"},"timelineItems"`, 1)
			case "kind":
				body = strings.Replace(body, "PullRequest", "Issue", 1)
			case "number":
				body = strings.Replace(body, `"number":7`, `"number":8`, 1)
			case "cursor":
				body = strings.Replace(body, `"next-page"`, `""`, 1)
			case "empty":
				body = lifecycleEnvelope("[]", `{"hasNextPage":true,"endCursor":"next-page"}`)
			case "event-kind":
				body = strings.Replace(body, "MergedEvent", "IssueComment", 1)
			case "event-id":
				body = strings.Replace(body, "merge-1", "", 1)
			case "event-time":
				body = strings.Replace(body, "2026-09-08T02:00:00Z", "invalid", 1)
			case "old-event":
				body = strings.Replace(body, "2026-09-08T02:00:00Z", "2026-09-07T02:00:00Z", 1)
			case "duplicate":
				body = lifecycleEnvelope(`[{"__typename":"ClosedEvent","id":"same","createdAt":"2026-09-08T02:00:00Z"},{"__typename":"ClosedEvent","id":"same","createdAt":"2026-09-08T02:00:00Z"}]`, `{"hasNextPage":false,"endCursor":"last"}`)
			case "errors":
				body = strings.Replace(body, `"data":`, `"errors":[{"message":"partial"}],"data":`, 1)
			case "stale":
				body = strings.Replace(body, `"cache":"miss"`, `"cache":"stale"`, 1)
			}
			client, calls := lifecycleClient(t, func() string { return body })
			if _, err := client.ReadLifecycle(context.Background(), lifecycleQuery(), nil); err == nil || *calls != 1 {
				t.Fatalf("incomplete page accepted or retried: %v calls=%d", err, *calls)
			}
		})
	}
}

func TestOctopoolLifecycleEmptyTerminalAndInvalidSelection(t *testing.T) {
	client, calls := lifecycleClient(t, func() string { return lifecycleEnvelope("[]", `{"hasNextPage":false,"endCursor":null}`) })
	page, err := client.ReadLifecycle(context.Background(), lifecycleQuery(), nil)
	if err != nil || !page.Terminal || len(page.Events) != 0 {
		t.Fatal(page, err)
	}
	q := lifecycleQuery()
	q.Number = 0
	if _, err = client.ReadLifecycle(context.Background(), q, nil); err == nil || *calls != 1 {
		t.Fatal("invalid selection dispatched")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = client.ReadLifecycle(ctx, lifecycleQuery(), nil); err == nil || *calls != 1 {
		t.Fatal("cancelled page dispatched")
	}
}

func TestOctopoolLifecycleTerminalDropsProviderEndCursor(t *testing.T) {
	raw := `{"__typename":"MergedEvent","id":"merge-1","createdAt":"2026-09-08T02:00:00Z","actor":null,"commit":null}`
	client, _ := lifecycleClient(t, func() string {
		return lifecycleEnvelope("["+raw+"]", `{"hasNextPage":false,"endCursor":"last-edge"}`)
	})
	page, err := client.ReadLifecycle(context.Background(), lifecycleQuery(), nil)
	if err != nil || !page.Terminal || page.NextCursor != "" || len(page.Events) != 1 || string(page.Events[0]) != raw {
		t.Fatalf("terminal page retained a continuation cursor: %#v %v", page, err)
	}
}

const lifecycleNotFoundBody = `{"data":{"repository":{"nameWithOwner":"fixture/repo","issueOrPullRequest":null}},"errors":[{"type":"NOT_FOUND","path":["repository","issueOrPullRequest"],"message":"private provider prose"}]}`

func TestOctopoolLifecycleUnavailableRequiresExactProviderEvidence(t *testing.T) {
	for _, test := range []struct{ name, body string }{
		{"exact", lifecycleNotFoundBody},
		{"forbidden", strings.Replace(lifecycleNotFoundBody, "NOT_FOUND", "FORBIDDEN", 1)},
		{"wrong path", strings.Replace(lifecycleNotFoundBody, `["repository","issueOrPullRequest"]`, `["repository"]`, 1)},
		{"wrong repository", strings.Replace(lifecycleNotFoundBody, "fixture/repo", "other/repo", 1)},
		{"missing parent field", strings.Replace(lifecycleNotFoundBody, `,"issueOrPullRequest":null`, "", 1)},
		{"non-null parent", strings.Replace(lifecycleNotFoundBody, `"issueOrPullRequest":null`, `"issueOrPullRequest":{}`, 1)},
		{"null repository", strings.Replace(lifecycleNotFoundBody, `{"nameWithOwner":"fixture/repo","issueOrPullRequest":null}`, "null", 1)},
		{"mixed errors", strings.Replace(lifecycleNotFoundBody, `"errors":[`, `"errors":[{"type":"FORBIDDEN"},`, 1)},
		{"duplicate key", strings.Replace(lifecycleNotFoundBody, `"type":"NOT_FOUND"`, `"type":"FORBIDDEN","type":"NOT_FOUND"`, 1)},
		{"folded error", strings.Replace(lifecycleNotFoundBody, `"type":"NOT_FOUND"`, `"type":"FORBIDDEN","Type":"NOT_FOUND"`, 1)},
		{"noncanonical error", strings.Replace(lifecycleNotFoundBody, `"type":`, `"Type":`, 1)},
		{"noncanonical path", strings.Replace(lifecycleNotFoundBody, `"path":`, `"Path":`, 1)},
		{"noncanonical parent", strings.Replace(lifecycleNotFoundBody, `"issueOrPullRequest":`, `"IssueOrPullRequest":`, 1)},
		{"noncanonical repository", strings.Replace(lifecycleNotFoundBody, `"repository":`, `"Repository":`, 1)},
		{"noncanonical repository name", strings.Replace(lifecycleNotFoundBody, `"nameWithOwner":`, `"NameWithOwner":`, 1)},
		{"folded parent", strings.Replace(lifecycleNotFoundBody, `"issueOrPullRequest":null`, `"IssueOrPullRequest":{},"issueOrPullRequest":null`, 1)},
		{"unicode folded parent", strings.Replace(lifecycleNotFoundBody, `"issueOrPullRequest":null`, `"iſsueOrPullRequest":{},"issueOrPullRequest":null`, 1)},
		{"folded repository", strings.Replace(lifecycleNotFoundBody, `"nameWithOwner":"fixture/repo"`, `"nameWithOwner":"other/repo","NameWithOwner":"fixture/repo"`, 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, calls := lifecycleClient(t, func() string {
				return `{"status":200,"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"miss"},"identity":{"kind":"github_app"},"body":` + test.body + `}`
			})
			q := lifecycleQuery()
			q.Cursor = "accepted-cursor"
			before := time.Now().UTC().Truncate(time.Microsecond)
			page, err := client.ReadLifecycle(context.Background(), q, nil)
			if *calls != 1 {
				t.Fatal("classification retried the provider")
			}
			if test.name != "exact" {
				if err == nil || page.Unavailable != nil {
					t.Fatal("ambiguous rejection accepted", page, err)
				}
				return
			}
			if err != nil || page.Unavailable == nil || !page.Unavailable.Valid() || page.Terminal || page.NextCursor != "" || len(page.Events) != 0 {
				t.Fatal("unavailable parent became an empty successful timeline", page, err)
			}
			u := page.Unavailable
			if u.ProviderResponseSHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(test.body))) || u.ObservedAt.Before(before) || u.ObservedAt.After(time.Now()) {
				t.Fatal("provider evidence was not bound to the complete response", u)
			}
		})
	}
}

func TestAppLifecycleUnavailablePreservesQuotaAndAuthority(t *testing.T) {
	for _, mode := range []string{"exact", "oversized", "duplicate", "folded error", "folded parent", "folded repository", "folded root", "folded path", "noncanonical error", "noncanonical parent", "unicode folded parent", "trailing", "partial response", "forbidden", "quota reserve"} {
		t.Run(mode, func(t *testing.T) {
			reset := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
			body := strings.Replace(lifecycleNotFoundBody, `"data":{`, fmt.Sprintf(`"data":{"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":4899,"resetAt":%q},`, reset.Format(time.RFC3339)), 1)
			switch mode {
			case "oversized":
				body = strings.Replace(body, "private provider prose", strings.Repeat("x", 129*1024), 1)
			case "duplicate":
				body = strings.Replace(body, `"type":"NOT_FOUND"`, `"type":"FORBIDDEN","type":"NOT_FOUND"`, 1)
			case "folded error":
				body = strings.Replace(body, `"type":"NOT_FOUND"`, `"type":"FORBIDDEN","Type":"NOT_FOUND"`, 1)
			case "noncanonical error":
				body = strings.Replace(body, `"type":`, `"Type":`, 1)
			case "noncanonical parent":
				body = strings.Replace(body, `"issueOrPullRequest":`, `"IssueOrPullRequest":`, 1)
			case "folded parent":
				body = strings.Replace(body, `"issueOrPullRequest":null`, `"IssueOrPullRequest":{},"issueOrPullRequest":null`, 1)
			case "unicode folded parent":
				body = strings.Replace(body, `"issueOrPullRequest":null`, `"iſsueOrPullRequest":{},"issueOrPullRequest":null`, 1)
			case "folded repository":
				body = strings.Replace(body, `"nameWithOwner":"fixture/repo"`, `"nameWithOwner":"other/repo","NameWithOwner":"fixture/repo"`, 1)
			case "folded root":
				body = strings.Replace(body, `"data":`, `"Data":null,"data":`, 1)
			case "folded path":
				body = strings.Replace(body, `"path":["repository","issueOrPullRequest"]`, `"path":["repository"],"Path":["repository","issueOrPullRequest"]`, 1)
			case "trailing":
				body += `{}`
			}
			calls := 0
			transport := appHTTPFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer synthetic-installation-token" {
					t.Error("changed App authority")
				}
				switch r.URL.Path {
				case "/rate_limit":
					remaining := 4900
					if mode == "quota reserve" {
						remaining = 2500
					}
					writeRateLimits(t, w, reset, 4900, remaining)
				case "/installation/repositories":
					fmt.Fprint(w, `{"total_count":1,"repositories":[`+appRepoJSON+`]}`)
				case "/repos/fixture/repo":
					fmt.Fprint(w, appRepoJSON)
				case "/graphql":
					calls++
					var request struct {
						Query     string
						Variables map[string]any
					}
					if json.NewDecoder(r.Body).Decode(&request) != nil || !strings.Contains(request.Query, "gitcrawlAppQuota: rateLimit") || request.Variables["number"] != float64(7) {
						t.Error("native quota or parent scope missing")
					}
					if mode == "forbidden" {
						w.WriteHeader(http.StatusForbidden)
					}
					if mode == "partial response" {
						w.WriteHeader(http.StatusPartialContent)
					}
					fmt.Fprint(w, body)
				default:
					t.Error("unexpected provider request", r.URL.Path)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, graph, err := newAppAcquisition(ctx, fixtureAppToken(), transport, privateQuotaTestDir(t))
			if mode == "quota reserve" {
				if err == nil || calls != 0 {
					t.Fatal("quota refusal dispatched lifecycle", err, calls)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			page, err := graph.ReadLifecycle(ctx, lifecycleQuery(), nil)
			if calls != 1 {
				t.Fatal("unexpected request count", calls)
			}
			if mode != "exact" {
				if err == nil || page.Unavailable != nil {
					t.Fatal("rejection was converted to a gap", page, err)
				}
				return
			}
			if err != nil || page.Unavailable == nil || page.Unavailable.ProviderResponseSHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(body))) {
				t.Fatal("App evidence missing", page, err)
			}
			if got := graph.SharedGraphQLQuotaAccounting().Outcomes["bodyConfirmed"]; got != 1 {
				t.Fatal("gap lost native quota settlement", graph.SharedGraphQLQuotaAccounting())
			}
		})
	}
}
