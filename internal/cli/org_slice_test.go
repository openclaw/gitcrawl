package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// No listener, network, credentials, runtime directories, or live archives.
var sliceRepo = gh.OrgRepository{ID: 17, NodeID: "R_17", FullName: "example/project"}

const sliceOld = "2020-01-01T00:00:00Z"

type sliceFixture struct {
	t             *testing.T
	reject        string
	updated       bool
	duplicate     bool
	history       []int
	confirmations int
}

func sliceConnection(rows []any) map[string]any {
	return map[string]any{"totalCount": len(rows), "nodes": rows, "pageInfo": map[string]any{"hasNextPage": false, "endCursor": nil}}
}
func sliceRepoGraph() map[string]any {
	return map[string]any{"databaseId": 17, "id": "R_17", "nameWithOwner": sliceRepo.FullName, "isPrivate": false, "visibility": "PUBLIC"}
}
func (f *sliceFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != "api.github.com" {
		f.t.Fatalf("unexpected request host: %s", req.URL.Host)
	}
	var v any
	meta := map[string]any{"id": 17, "node_id": "R_17", "full_name": sliceRepo.FullName, "private": false, "visibility": "public", "owner": map[string]any{"login": "example", "type": "Organization"}}
	switch req.URL.Path {
	case "/rate_limit":
		q := map[string]any{"limit": 20000, "remaining": 19000, "reset": time.Now().Add(time.Hour).Unix()}
		v = map[string]any{"resources": map[string]any{"core": q, "graphql": q}}
	case "/repos/example/project":
		f.confirmations++
		if f.reject == "post" && f.confirmations == 2 {
			meta["visibility"] = "internal"
		}
		v = meta
	case "/repos/example/project/issues/8":
		v = map[string]any{"id": 888, "number": 8, "node_id": "PR_8", "repository_url": "https://api.github.com/repos/example/project", "pull_request": map[string]any{"url": "https://api.github.com/repos/example/project/pulls/8"}}
	case "/graphql":
		var request struct {
			Query     string
			Variables map[string]any
		}
		if e := json.NewDecoder(req.Body).Decode(&request); e != nil {
			f.t.Fatal(e)
		}
		data := map[string]any{"rateLimit": map[string]any{"remaining": 19000, "cost": 1, "limit": 20000, "resetAt": "2099-01-01T00:00:00Z"}}
		r := sliceRepoGraph()
		q := request.Query
		if strings.Contains(q, "orderBy:") {
			kind := "issues"
			ids := []int{1, 2, 3, 4, 5}
			more := false
			total := 6
			if strings.Contains(q, "pullRequests(first:") {
				kind = "pullRequests"
				ids = []int{8}
				total = 1
			} else if request.Variables["after"] == nil {
				more = true
			} else {
				ids = []int{6}
				if f.duplicate {
					ids = []int{1}
				}
			}
			rows := []any{}
			for _, n := range ids {
				at := sliceOld
				if f.updated && n == 1 {
					at = time.Now().UTC().Format(time.RFC3339)
				}
				rows = append(rows, map[string]any{"number": n, "updatedAt": at})
			}
			page := sliceConnection(rows)
			page["totalCount"] = total
			page["pageInfo"] = map[string]any{"hasNextPage": more, "endCursor": "more"}
			r[kind] = page
			data["repository"] = r
			if f.reject == "discover" {
				r["visibility"] = "PRIVATE"
			}
		} else if strings.Contains(q, "issueOrPullRequest(number:") {
			if f.reject == "history" {
				r["id"] = "different"
			}
			for _, alias := range regexp.MustCompile(`(n\d+): issueOrPullRequest\(number:(\d+)\)`).FindAllStringSubmatch(q, -1) {
				n, _ := strconv.Atoi(alias[2])
				f.history = append(f.history, n)
				updated := sliceOld
				body := "original"
				if f.updated && n == 1 {
					updated = time.Now().UTC().Format(time.RFC3339)
					body = "edited"
				}
				node := map[string]any{"id": fmt.Sprintf("I_%d", n), "__typename": "Issue", "fullDatabaseId": 100 + n, "number": n, "title": "parent", "body": body, "state": "OPEN", "createdAt": sliceOld, "updatedAt": updated, "repository": sliceRepoGraph(), "labels": sliceConnection([]any{}), "assignees": sliceConnection([]any{}), "comments": sliceConnection([]any{map[string]any{"id": fmt.Sprintf("IC_%d", n), "__typename": "IssueComment", "fullDatabaseId": 1000 + n, "body": "published", "createdAt": sliceOld, "updatedAt": sliceOld, "publishedAt": sliceOld}})}
				if f.reject == "children" {
					node["comments"].(map[string]any)["totalCount"] = 2
				}
				if n == 8 {
					node["id"] = "PR_8"
					node["__typename"] = "PullRequest"
					node["headRepository"] = sliceRepoGraph()
					node["baseRepository"] = sliceRepoGraph()
					node["baseRefOid"] = "base"
					node["headRefOid"] = "head"
					node["reviews"] = sliceConnection([]any{map[string]any{"id": "review_1", "fullDatabaseId": 33, "__typename": "PullRequestReview", "body": "review", "state": "APPROVED", "submittedAt": sliceOld, "createdAt": sliceOld, "updatedAt": sliceOld, "comments": sliceConnection([]any{})}})
					inline := map[string]any{"id": "RC_8", "__typename": "PullRequestReviewComment", "fullDatabaseId": 81, "body": "line note", "state": "SUBMITTED", "createdAt": sliceOld, "updatedAt": sliceOld, "publishedAt": sliceOld}
					node["reviewThreads"] = sliceConnection([]any{map[string]any{"id": "RT_8", "__typename": "PullRequestReviewThread", "path": "fixture.go", "isResolved": true, "isOutdated": false, "viewerCanResolve": false, "viewerCanUnresolve": false, "viewerCanReply": false, "comments": sliceConnection([]any{inline})}})
				}
				r[alias[1]] = node
			}
			data["repository"] = r
		}
		v = map[string]any{"data": data}
	default:
		f.t.Fatalf("unexpected request %s", req.URL.Path)
	}
	b, e := json.Marshal(v)
	if e != nil {
		f.t.Fatal(e)
	}
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(b)), Request: req}, nil
}
func (f *sliceFixture) client() *gh.Client {
	return gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}})
}
func sliceArchive(t *testing.T, path string) *store.Store {
	s, e := store.Open(t.Context(), path)
	if e != nil {
		t.Fatal(e)
	}
	return s
}
func sliceCount(t *testing.T, s *store.Store, q string) int {
	t.Helper()
	var n int
	if e := s.DB().QueryRow(q).Scan(&n); e != nil {
		t.Fatal(e)
	}
	return n
}
func TestOrgSliceResumesAndHydratesBeforeBaseline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive.db")
	f := &sliceFixture{t: t}
	s := sliceArchive(t, path)
	defer func() { s.Close() }()
	app := New()
	run := func() {
		t.Helper()
		before := len(f.history)
		if e := app.orgSlice(t.Context(), s, f.client(), sliceRepo); e != nil {
			t.Fatal(e)
		}
		if len(f.history)-before > orgHistoryBatch {
			t.Fatal("unbounded slice")
		}
	}
	for range 2 {
		run()
	}
	if sliceCount(t, s, "select count(*) from analytics_coverage") != 0 {
		t.Fatal("discovery certified coverage")
	}
	s.Close()
	s = sliceArchive(t, path)
	for i := 0; i < 12 && sliceCount(t, s, "select count(*) from analytics_coverage") == 0; i++ {
		run()
	}
	if sliceCount(t, s, "select count(*) from analytics_coverage where complete=1 and issues=6 and pull_requests=1") != 1 || len(f.history) != 7 {
		t.Fatalf("incomplete or replayed history: %v", f.history)
	}
	for _, q := range []string{"select count(*) from threads", "select count(*) from comments where comment_type='issue_comment'"} {
		if sliceCount(t, s, q) != 7 {
			t.Fatal(q)
		}
	}
	for _, q := range []string{"select count(*) from comments where comment_type='pull_review' and body='review'", "select count(*) from comments where comment_type='pull_review_comment' and body='line note'", "select count(*) from pull_request_review_threads where review_thread_id='RT_8' and is_resolved=1", "select count(*) from pull_request_details", "select count(*) from pull_request_review_thread_syncs", "select count(*) from threads where github_id='888'"} {
		if sliceCount(t, s, q) != 1 {
			t.Fatal(q)
		}
	}
	f.updated = true
	for range 3 {
		run()
	}
	if len(f.history) != 8 || f.history[7] != 1 || sliceCount(t, s, "select count(*) from threads where body='edited'") != 1 {
		t.Fatalf("incremental replayed or missed history: %v", f.history)
	}
}
func TestOrgSliceRejectsBeforeIngest(t *testing.T) {
	for _, reject := range []string{"discover", "history", "children", "post"} {
		t.Run(reject, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			f := &sliceFixture{t: t}
			app := New()
			if reject != "discover" {
				for range 2 {
					if e := app.orgSlice(t.Context(), s, f.client(), sliceRepo); e != nil {
						t.Fatal(e)
					}
				}
			}
			before, _ := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
			f.reject = reject
			f.confirmations = 0
			if e := app.orgSlice(t.Context(), s, f.client(), sliceRepo); e == nil {
				t.Fatal("accepted unsafe response")
			}
			after, _ := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
			if before != after {
				t.Fatal("checkpoint moved")
			}
			for _, table := range []string{"repositories", "threads", "comments", "analytics_coverage", "analytics_fetch_attempts"} {
				if sliceCount(t, s, "select count(*) from "+table) != 0 {
					t.Fatal("unexpected writes to " + table)
				}
			}
		})
	}
}
func TestOrgSliceDuplicateAcrossPagesIsNotCoverage(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	f := &sliceFixture{t: t, duplicate: true}
	app := New()
	for range 9 {
		if e := app.orgSlice(t.Context(), s, f.client(), sliceRepo); e != nil {
			t.Fatal(e)
		}
	}
	if sliceCount(t, s, "select count(*) from analytics_coverage") != 0 {
		t.Fatal("duplicate page member certified coverage")
	}
}

func TestOrgHydratePreservesRecordEfficientLegacyPR(t *testing.T) {
	ctx := gh.WithOrgRepository(t.Context(), sliceRepo)
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	if _, err := s.EnableRecordEfficiency(ctx, sliceOld); err != nil {
		t.Fatal(err)
	}
	f := &sliceFixture{t: t}
	hydrate := func() {
		t.Helper()
		if err := orgHydrate(ctx, s, f.client(), sliceRepo, "example", "project", 1, []int{8}); err != nil {
			t.Fatal(err)
		}
	}
	hydrate()
	if sliceCount(t, s, `select count(*) from threads where github_id='888' and body='original'`) != 1 {
		t.Fatal("new PR lost backing ID or GraphQL content")
	}
	// Simulate the opaque ID retained by a prior installed projector.
	if _, err := s.DB().Exec(`update threads set github_id='PR_8' where number=8`); err != nil {
		t.Fatal(err)
	}
	hydrate()
	if sliceCount(t, s, `select count(*) from threads where github_id='PR_8' and body='original'`) != 1 || sliceCount(t, s, `select count(*) from thread_checks`) != 1 || sliceCount(t, s, `select count(*) from comments where body='line note'`) != 1 {
		t.Fatal("legacy identity, checks or submitted content lost")
	}
}
