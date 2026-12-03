package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var orgGuardWant = OrgRepository{ID: 42, NodeID: "R_fixture", FullName: "fixture/repo"}

func orgGuardRepo() map[string]any {
	return map[string]any{"databaseId": 42, "id": "R_fixture", "nameWithOwner": "fixture/repo", "visibility": "PUBLIC", "isPrivate": false}
}
func orgGuardNode() map[string]any {
	n := historyTestNode()
	n["repository"] = orgGuardRepo()
	n["baseRepository"] = orgGuardRepo()
	n["headRepository"] = orgGuardRepo()
	return n
}
func orgGuardClient(t *testing.T, handle func(string, map[string]any)) *Client {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req graphqlEnvelope
		if e := json.NewDecoder(r.Body).Decode(&req); e != nil || r.URL.Path != "/graphql" {
			t.Errorf("unexpected request: %v %s", e, r.URL.Path)
			http.Error(w, "request", 400)
			return
		}
		data := map[string]any{"rateLimit": map[string]any{"cost": 1, "remaining": 18000, "resetAt": "2099-01-01T01:00:00Z"}}
		handle(req.Query, data)
		json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	t.Cleanup(s.Close)
	return New(Options{BaseURL: s.URL})
}
func TestOrgGuardHistoryRaw(t *testing.T) {
	ctx := WithOrgRepository(context.Background(), orgGuardWant)
	c := orgGuardClient(t, func(q string, data map[string]any) {
		if !strings.Contains(q, "issueOrPullRequest") {
			return
		}
		if strings.Count(q, orgRepositoryFields) != 4 || !strings.Contains(q, "isPrivate visibility") {
			t.Error("missing repository identity fields")
		}
		r := orgGuardRepo()
		n := orgGuardNode()
		r["n0"] = n
		draft := map[string]any{"id": "draft", "__typename": "PullRequestReviewComment", "fullDatabaseId": 31, "state": "PENDING", "body": "secret-inline"}
		published := map[string]any{"id": "published", "__typename": "PullRequestReviewComment", "fullDatabaseId": 32, "state": "SUBMITTED", "body": "public-inline"}
		n["reviews"] = historyTestConnection(map[string]any{"id": "pending", "__typename": "PullRequestReview", "fullDatabaseId": 20, "state": "PENDING", "body": "secret-review", "comments": historyTestConnection(draft)}, map[string]any{"id": "approved", "__typename": "PullRequestReview", "fullDatabaseId": 21, "state": "APPROVED", "comments": historyTestConnection(draft, published)})
		thread := func(id string, cs ...any) map[string]any {
			return map[string]any{"id": id, "__typename": "PullRequestReviewThread", "isResolved": false, "isOutdated": false, "viewerCanResolve": false, "viewerCanUnresolve": false, "viewerCanReply": false, "comments": historyTestConnection(cs...)}
		}
		n["reviewThreads"] = historyTestConnection(thread("secret-thread", draft), thread("public-thread", draft, published))
		r["unrequested"] = "secret-root"
		n["headRepository"] = map[string]any{"nameWithOwner": "secret-fork", "visibility": "PRIVATE", "isPrivate": true}
		n["headRefName"] = "secret-branch"
		n["headRefOid"] = "secret-oid"
		data["repository"] = r
	})
	b, e := c.FetchGraphQLHistory(ctx, "fixture", "repo", []int{1}, nil)
	if e != nil {
		t.Fatal(e)
	}
	raw, e := json.Marshal(b)
	if e != nil || strings.Contains(string(raw), "secret-") {
		t.Fatalf("unadmitted raw or projected metadata: %s", raw)
	}
	if len(b.Items) != 1 || len(b.Items[0].Reviews) != 1 || len(b.Items[0].ReviewThreads) != 1 || len(b.Items[0].ReviewComments) != 1 || b.Items[0].ReviewComments[0]["body"] != "public-inline" {
		t.Fatal("lost published review evidence")
	}
	r := b.Repository
	if r["id"] != json.Number("42") || r["node_id"] != "R_fixture" || r["full_name"] != "fixture/repo" || r["private"] != false || r["visibility"] != "public" {
		t.Fatalf("bad canonical repository: %+v", r)
	}
}
func TestOrgGuardHistoryDenials(t *testing.T) {
	for _, scope := range []string{"root", "item", "base"} {
		for _, field := range []string{"isPrivate", "visibility", "id", "databaseId", "nameWithOwner"} {
			t.Run(scope+"/"+field, func(t *testing.T) {
				c := orgGuardClient(t, func(q string, data map[string]any) {
					if !strings.Contains(q, "issueOrPullRequest") {
						return
					}
					r := orgGuardRepo()
					n := orgGuardNode()
					r["n0"] = n
					subject := r
					if scope == "item" {
						subject = historyMap(n["repository"])
					} else if scope == "base" {
						subject = historyMap(n["baseRepository"])
					}
					subject[field] = map[string]any{"isPrivate": true, "visibility": "INTERNAL", "id": "R_moved", "databaseId": 43, "nameWithOwner": "Fixture/repo"}[field]
					data["repository"] = r
				})
				b, e := c.FetchGraphQLHistory(WithOrgRepository(context.Background(), orgGuardWant), "fixture", "repo", []int{1}, nil)
				if e == nil || b.Repository != nil || len(b.Items) > 0 {
					t.Fatalf("accepted ambiguous identity: %v", e)
				}
			})
		}
	}
}
func TestOrgGuardContinuation(t *testing.T) {
	for _, typ := range []string{"PullRequest", "PullRequestReview", "PullRequestReviewThread"} {
		for _, good := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/%v", typ, good), func(t *testing.T) {
				pages := 0
				c := orgGuardClient(t, func(q string, data map[string]any) {
					if strings.Contains(q, "issueOrPullRequest") {
						n := orgGuardNode()
						r := orgGuardRepo()
						data["repository"] = r
						r["n0"] = n
						parent := n
						if typ != "PullRequest" {
							parent = map[string]any{"id": "nested", "__typename": typ, "state": "APPROVED", "fullDatabaseId": 22, "isResolved": false, "isOutdated": false, "viewerCanResolve": false, "viewerCanUnresolve": false, "viewerCanReply": false}
							key := "reviews"
							if typ == "PullRequestReviewThread" {
								key = "reviewThreads"
							}
							n[key] = historyTestConnection(parent)
						}
						parent["comments"] = map[string]any{"nodes": []any{}, "totalCount": 1, "pageInfo": map[string]any{"hasNextPage": true, "endCursor": "continue"}}
					}
					if strings.Contains(q, "node(id:") {
						pages++
						fragment := "repository { " + orgRepositoryFields + " }"
						id := "PR_fixture"
						if typ != "PullRequest" {
							fragment = "pullRequest { " + fragment + " }"
							id = "nested"
						}
						if !strings.Contains(q, fragment) {
							t.Error("missing node-local repository probe")
						}
						r := orgGuardRepo()
						if !good {
							r["visibility"] = "PRIVATE"
							r["id"] = "secret-continuation"
						}
						p := map[string]any{"id": id, "comments": historyTestConnection(map[string]any{"__typename": "IssueComment", "id": "C1", "fullDatabaseId": 22, "state": "SUBMITTED"})}
						if typ == "PullRequest" {
							p["repository"] = r
						} else {
							p["pullRequest"] = map[string]any{"repository": r}
						}
						data["node"] = p
					}
				})
				b, e := c.FetchGraphQLHistory(WithOrgRepository(context.Background(), orgGuardWant), "fixture", "repo", []int{1}, nil)
				if pages != 1 || (e == nil) != good {
					t.Fatalf("pages=%d, err=%v", pages, e)
				}
				if !good {
					_, _, proof := HistoryFailureDetails(e)
					if b.Repository != nil || strings.Contains(string(proof), "secret-continuation") {
						t.Fatal("rejected page escaped")
					}
				}
			})
		}
	}
}
func TestOrgGuardDiscoveryAndReviewState(t *testing.T) {
	ctx := WithOrgRepository(context.Background(), orgGuardWant)
	c := orgGuardClient(t, func(q string, d map[string]any) {
		if strings.Contains(q, "repository(owner:") {
			if !strings.Contains(q, orgRepositoryFields) {
				t.Error("no repository proof requested")
			}
			r := orgGuardRepo()
			r["isPrivate"] = true
			r["n0"] = orgGuardNode()
			r["issues"] = historyTestConnection()
			d["repository"] = r
		}
	})
	if _, e := c.UpdatedNumbers(ctx, "fixture", "repo", "issues", "", time.Time{}); e == nil {
		t.Fatal("private discovery")
	}
	if _, e := c.FetchGraphQLReviewState(ctx, "fixture", "repo", []int{1}, nil); e == nil {
		t.Fatal("private review state")
	}
}
func TestOrgGuardAmbiguousOrRejectedResponse(t *testing.T) {
	for _, raw := range []string{`{"data":{"node":{"visibility":"PRIVATE","visibility":"PUBLIC"}}}`, `{"data":{},"data":{}}`, `{"data":{}} {}`} {
		if err := decodeOrgGraphQLEnvelope(strings.NewReader(raw), &graphqlResponseEnvelope{}); err == nil {
			t.Fatalf("accepted ambiguous response: %s", raw)
		}
	}
	for _, status := range []int{200, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", "/secret-repo")
				w.WriteHeader(status)
				fmt.Fprint(w, `{"data":{"node":{"id":"secret-node"}},"errors":[{"message":"secret-private","type":"FORBIDDEN"}]}`)
			}))
			defer s.Close()
			c := New(Options{BaseURL: s.URL})
			_, e := c.FetchGraphQLHistory(WithOrgRepository(context.Background(), orgGuardWant), "fixture", "repo", []int{1}, nil)
			if e == nil {
				t.Fatal("accepted rejected response")
			}
			_, _, proof := HistoryFailureDetails(e)
			if strings.Contains(e.Error()+string(proof), "secret-") {
				t.Fatal("private error data escaped")
			}
		})
	}
}

func TestOrgScopedQuotaRejection(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"errors":[{"type":"RATE_LIMITED","message":"private detail"}]}`)
	}))
	defer s.Close()
	_, err := New(Options{BaseURL: s.URL}).FetchGraphQLHistory(WithOrgRepository(t.Context(), orgGuardWant), "fixture", "repo", []int{1}, nil)
	if !IsRateLimited(err) || strings.Contains(err.Error(), "private detail") {
		t.Fatalf("unsafe quota result: %v", err)
	}
}

func TestOrgInvalidHistoryDoesNotRetainDraftEvidence(t *testing.T) {
	c := orgGuardClient(t, func(q string, d map[string]any) {
		if !strings.Contains(q, "issueOrPullRequest") {
			return
		}
		r := orgGuardRepo()
		n := orgGuardNode()
		n["reviews"] = historyTestConnection(map[string]any{"id": "secret-draft-node", "__typename": "PullRequestReview", "state": "PENDING"})
		r["n0"] = n
		d["repository"] = r
	})
	b, err := c.FetchGraphQLHistory(WithOrgRepository(t.Context(), orgGuardWant), "fixture", "repo", []int{1}, nil)
	if err == nil || b.Repository != nil {
		t.Fatal("accepted malformed history")
	}
	_, _, receipt := HistoryFailureDetails(err)
	if strings.Contains(string(receipt), "secret-draft-node") {
		t.Fatal("private draft ID in failure receipt")
	}
}
func TestOrgDeletedContinuationRemainsItemDebt(t *testing.T) {
	pages := 0
	c := orgGuardClient(t, func(q string, d map[string]any) {
		if strings.Contains(q, "issueOrPullRequest") {
			n := orgGuardNode()
			r := orgGuardRepo()
			d["repository"] = r
			r["n0"] = n
			n["comments"] = map[string]any{"nodes": []any{}, "totalCount": 1, "pageInfo": map[string]any{"hasNextPage": true, "endCursor": "next"}}
		}
		if strings.Contains(q, "node(id:") {
			pages++
			d["node"] = nil
		}
	})
	b, e := c.FetchGraphQLHistory(WithOrgRepository(t.Context(), orgGuardWant), "fixture", "repo", []int{1}, nil)
	if pages != 1 || e == nil || IsOrgIdentityError(e) || b.Repository != nil || len(b.Items) != 0 {
		t.Fatal("deleted continuation certified or revoked", pages, b, e)
	}
}
