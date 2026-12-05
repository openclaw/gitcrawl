package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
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
	editAt        time.Time
	poison        int
	fault         string
	updated       bool
	duplicate     bool
	history       []int
	confirmations int
}

func (f *sliceFixture) editTime() string {
	if f.editAt.IsZero() {
		return time.Now().UTC().Format(time.RFC3339)
	}
	return f.editAt.Format(time.RFC3339)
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
		if f.reject == "post-discovery" && f.confirmations == 2 || f.reject == "post" && len(f.history) > 0 {
			meta["visibility"] = "internal"
		}
		v = meta
	case "/repos/example/project/issues/8":
		v = map[string]any{"id": 888, "number": 8, "node_id": "PR_8", "repository_url": "https://api.github.com/repos/example/project", "pull_request": map[string]any{"url": "https://api.github.com/repos/example/project/pulls/8"}}
		if f.reject == "backing" {
			v.(map[string]any)["repository_url"] = "https://api.github.com/repos/example/other"
		}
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
		if strings.Contains(q, "owner {__typename login ... on Organization {databaseId}}") {
			r["owner"] = map[string]any{"__typename": "Organization", "login": "example", "databaseId": 42}
		}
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
					at = f.editTime()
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
			bad := false
			for _, alias := range regexp.MustCompile(`(n\d+): issueOrPullRequest\(number:(\d+)\)`).FindAllStringSubmatch(q, -1) {
				n, _ := strconv.Atoi(alias[2])
				f.history = append(f.history, n)
				if n == f.poison {
					bad = true
				}
				updated := sliceOld
				body := "original"
				if f.updated && n == 1 {
					updated = f.editTime()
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
				if n == f.poison && f.fault == "null" {
					r[alias[1]] = nil
				}
				if n == f.poison && f.fault == "children" {
					node["comments"].(map[string]any)["totalCount"] = 2
				}
			}
			data["repository"] = r
			if bad {
				switch f.fault {
				case "missing", "quota":
					typ := "NOT_FOUND"
					if f.fault == "quota" {
						typ = "RATE_LIMITED"
					}
					v = map[string]any{"errors": []any{map[string]any{"type": typ, "message": "fixture"}}, "data": data}
				case "timeout":
					<-req.Context().Done()
					return nil, req.Context().Err()
				}
			}
		}
		if v == nil {
			v = map[string]any{"data": data}
		}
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
	for _, reject := range []string{"discover", "post-discovery", "history", "children", "post"} {
		t.Run(reject, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			f := &sliceFixture{t: t}
			app := New()
			before, _ := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
			f.reject = reject
			f.confirmations = 0
			if e := app.orgSlice(t.Context(), s, f.client(), sliceRepo); e == nil || (reject != "children" && !gh.IsOrgIdentityError(e)) {
				t.Fatalf("missing appropriate denial: %v", e)
			}
			after, _ := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
			if reject == "discover" || reject == "post-discovery" {
				if before != after {
					t.Fatal("accepted unbound discovery")
				}
			} else {
				var p orgSliceState
				if e := json.Unmarshal([]byte(after), &p); e != nil {
					t.Fatal(e)
				}
				if p.Lanes[0].Owed != 4 || p.Lanes[0].Members != 0 || p.Through != "" {
					t.Fatal("unsafe data was counted", p)
				}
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

// Restarts open the same SQLite file. Only the fixture clock advances; the
// native archive and counter checks use real store and projector operations.
func TestOrgSlicePoisonDoesNotStarveArchive(t *testing.T) {
	for _, fault := range []string{"missing", "null", "children", "timeout", "quota"} {
		t.Run(fault, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "archive.db")
			s := sliceArchive(t, path)
			defer func() { s.Close() }()
			f := &sliceFixture{t: t, poison: 2, fault: fault}
			app := New()
			at := time.Now().UTC()
			run := func() error {
				ctx := t.Context()
				if fault == "timeout" {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, orgHydrationStartWindow+time.Second)
					defer cancel()
				}
				return app.orgSliceAt(ctx, s, f.client(), sliceRepo, at)
			}
			ok := func() {
				t.Helper()
				if e := run(); e != nil {
					t.Fatal(e)
				}
			}
			e := run()
			if e == nil || fault == "null" && gh.IsOrgIdentityError(e) || fault == "timeout" && !errors.Is(e, context.DeadlineExceeded) || fault == "quota" && !gh.IsRateLimited(e) {
				t.Fatalf("unexpected %s denial: %v", fault, e)
			}
			// No partial batch gets through. The single owner can resume from these
			// reservations after a new positive grant, quota window, or process restart.
			if sliceCount(t, s, "select count(*) from threads") != 0 {
				t.Fatal("accepted partial batch")
			}
			s.Close()
			s = sliceArchive(t, path)
			for range 12 {
				ok()
			}
			if sliceCount(t, s, "select count(*) from threads where number in (5,6,8)") != 3 {
				t.Fatal("other lane, next peer, or next page starved", f.history)
			}
			calls := f.confirmations
			for range 10 {
				ok()
			}
			if f.confirmations != calls {
				t.Fatal("hot loop while waiting for next work")
			}
			// All four members of the poisoned batch get individual repair turns. The
			// second item fails again; third and fourth must still make progress.
			at = at.Add(time.Minute + time.Second)
			failures := 0
			for range 16 {
				if e := run(); e != nil {
					failures++
				}
			}
			if failures != 1 || sliceCount(t, s, "select count(*) from threads") != 6 || sliceCount(t, s, "select count(*) from threads where number=2") != 0 {
				t.Fatal("healthy peers starved", failures, f.history)
			}
			p := func() orgSliceState {
				t.Helper()
				raw, e := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
				if e != nil {
					t.Fatal(e)
				}
				var v orgSliceState
				if e = json.Unmarshal([]byte(raw), &v); e != nil {
					t.Fatal(e)
				}
				return v
			}()
			if p.Lanes[0].Owed != 1 || p.Lanes[0].Members != 5 || p.Through != "" || p.Scanned == "" || sliceCount(t, s, "select count(*) from analytics_coverage where complete=1") != 0 {
				t.Fatal("certified incomplete history", p)
			}
			// Later healthy edits are acquired even while a permanently missing
			// member prevents baseline publication.
			f.updated = true
			at = at.Add(time.Minute)
			f.editAt = at
			for range 8 {
				ok()
			}
			if sliceCount(t, s, "select count(*) from threads where number=1 and body='edited'") != 1 || sliceCount(t, s, "select count(*) from analytics_coverage where complete=1") != 0 {
				t.Fatal("gap blocked live healthy updates")
			}
			f.updated = false
			// A missing parent's exponent/next date persists. Even if rediscovered, no
			// repeated poll probes it early. Make sure native peer history is unchanged.
			checksum := func() [32]byte {
				t.Helper()
				var body string
				if e := s.DB().QueryRow("select raw_json from threads where number=6").Scan(&body); e != nil {
					t.Fatal(e)
				}
				return sha256.Sum256([]byte(body))
			}
			before := checksum()
			attempts := len(f.history)
			for range 6 {
				ok()
			}
			if len(f.history) != attempts {
				t.Fatal("early retry", f.history)
			}
			s.Close()
			s = sliceArchive(t, path)
			f.poison = 0
			at = at.Add(2 * time.Minute)
			for j := 0; j < 15 && sliceCount(t, s, "select count(*) from analytics_coverage where complete=1") == 0; j++ {
				ok()
			}
			if before != checksum() || sliceCount(t, s, "select count(*) from threads") != 7 || sliceCount(t, s, "select count(*) from analytics_coverage where complete=1 and issues=6 and pull_requests=1") != 1 {
				t.Fatal("repair did not reconcile", f.history)
			}
		})
	}
}
func TestOrgSliceLocalBackingMismatchRevokes(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	f := &sliceFixture{t: t}
	a := New()
	if e := a.orgSlice(t.Context(), s, f.client(), sliceRepo); e != nil {
		t.Fatal(e)
	}
	f.reject = "backing"
	e := a.orgSlice(t.Context(), s, f.client(), sliceRepo)
	if !gh.IsOrgIdentityError(e) || sliceCount(t, s, "select count(*) from threads where number=8") != 0 || sliceCount(t, s, "select count(*) from pull_request_details") != 0 {
		t.Fatalf("unbound backing issue not denied for revocation: %v", e)
	}
}
func TestOrgSliceFailedEditInvalidatesPriorReceipt(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	f := &sliceFixture{t: t}
	a := New()
	at := time.Now().UTC()
	run := func() error { return a.orgSliceAt(t.Context(), s, f.client(), sliceRepo, at) }
	for j := 0; j < 15 && sliceCount(t, s, "select count(*) from analytics_coverage where complete=1") == 0; j++ {
		if e := run(); e != nil {
			t.Fatal(e)
		}
	}
	if sliceCount(t, s, "select count(*) from analytics_coverage where complete=1") != 1 {
		t.Fatal("missing initial complete coverage")
	}
	at = at.Add(time.Minute)
	f.updated = true
	f.editAt = at
	f.poison = 1
	f.fault = "missing"
	var failure error
	for j := 0; j < 5 && failure == nil; j++ {
		failure = run()
	}
	if failure == nil {
		t.Fatal("missing denial")
	}
	raw, e := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
	if e != nil {
		t.Fatal(e)
	}
	var p orgSliceState
	if e = json.Unmarshal([]byte(raw), &p); e != nil {
		t.Fatal(e)
	}
	m, e := s.AnalyticsState(t.Context(), "core_baseline_verified:"+sliceRepo.FullName)
	if e != nil {
		t.Fatal(e)
	}
	if p.Lanes[0].Members != 5 || p.Lanes[0].Owed != 1 || m != "0" || sliceCount(t, s, "select count(*) from analytics_coverage where complete=1") != 0 || sliceCount(t, s, "select count(*) from threads where number=1 and body='original'") != 1 {
		t.Fatal("old parent counted, overwritten or certified", p, m)
	}
}
