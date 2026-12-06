package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdmittedBackingPrefetchOverlapsHistoryAndKeepsExactRevision(t *testing.T) {
	for _, mode := range []string{"accepted", "credential_rotation", "rest_throttle"} {
		t.Run(mode, func(t *testing.T) { backingPrefetchWire(t, mode) })
	}
}
func backingPrefetchWire(t *testing.T, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	ctx = WithOrgID(WithOrgRepository(ctx, orgGuardWant), 99)
	restStarted, graphStarted := make(chan struct{}), make(chan struct{})
	var restOnce, graphOnce sync.Once
	secondREST, graphCancelled := make(chan struct{}), make(chan struct{})
	var drainingSawCancel atomic.Bool
	var active atomic.Bool
	var reads atomic.Int32
	reset := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	var client *Client
	var rotated atomic.Bool
	var secondGraph atomic.Int32
	client = New(Options{TokenProvider: func(call context.Context) (string, error) {
		lock, _ := call.Value(rateLimitRequestLockKey{}).(*rateLimitReserve)
		if active.Load() && mode == "credential_rotation" && lock == client.reserve {
			select {
			case <-restStarted:
				rotated.Store(true)
			case <-call.Done():
				return "", call.Err()
			}
		}
		if rotated.Load() {
			return "ghs_fixture_successor", nil
		}
		return "ghs_fixture", nil
	}, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
		head := http.Header{}
		head.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		var body any
		switch req.URL.Path {
		case "/rate_limit":
			body = map[string]any{"resources": map[string]any{"core": map[string]any{"limit": 20000, "remaining": 19000, "reset": reset.Unix()}}}
		case "/repos/fixture/repo/issues/2":
			if mode != "rest_throttle" {
				return nil, errors.New("unselected speculative request")
			}
			close(secondREST)
			<-req.Context().Done()
			select {
			case <-graphCancelled:
				drainingSawCancel.Store(true)
			case <-time.After(2 * time.Second):
				return nil, errors.New("graph was not cancelled during REST sibling cleanup")
			}
			return nil, req.Context().Err()
		case "/repos/fixture/repo/issues/1":
			head.Set("X-Ratelimit-Resource", "core")
			head.Set("X-Ratelimit-Limit", "20000")
			head.Set("X-Ratelimit-Remaining", "18999")
			head.Set("X-Ratelimit-Reset", fmt.Sprint(reset.Unix()))
			if active.Load() {
				reads.Add(1)
				restOnce.Do(func() { close(restStarted) })
				if mode == "rest_throttle" {
					select {
					case <-graphStarted:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
					select {
					case <-secondREST:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
					head.Set("Retry-After", "27")
					return &http.Response{Request: req, StatusCode: 429, Header: head, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				}
				if mode != "credential_rotation" {
					select {
					case <-graphStarted:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}
			}
			body = map[string]any{"id": 777, "number": 1, "node_id": "PR_fixture", "repository_url": "https://api.github.com/repos/fixture/repo", "pull_request": map[string]string{"url": "https://api.github.com/repos/fixture/repo/pulls/1"}, "updated_at": "2026-01-02T00:00:00Z"}
		case "/graphql":
			var reqBody graphqlEnvelope
			if e := json.NewDecoder(req.Body).Decode(&reqBody); e != nil {
				return nil, e
			}
			if active.Load() && mode == "rest_throttle" {
				graphOnce.Do(func() { close(graphStarted) })
				if strings.Contains(reqBody.Query, "issueOrPullRequest") {
					secondGraph.Add(1)
				}
				select {
				case <-req.Context().Done():
					close(graphCancelled)
					return nil, req.Context().Err()
				case <-time.After(2 * time.Second):
					return nil, errors.New("REST failure did not cancel graph")
				}
			}
			data := map[string]any{"rateLimit": map[string]any{"cost": 1, "limit": 20000, "remaining": 18000, "resetAt": reset.Format(time.RFC3339)}}
			root := orgGuardRepo()
			root["owner"] = map[string]any{"__typename": "Organization", "databaseId": 99, "login": "fixture"}
			if strings.Contains(reqBody.Query, "orderBy:") {
				root["issues"] = map[string]any{"totalCount": 1, "pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{map[string]any{"number": 1, "updatedAt": "2026-01-02T00:00:00Z"}}}
				data["repository"] = root
			}
			if strings.Contains(reqBody.Query, "issueOrPullRequest") {
				if active.Load() {
					graphOnce.Do(func() { close(graphStarted) })
					select {
					case <-restStarted:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}
				root["n0"] = orgGuardNode()
				data["repository"] = root
			}
			body = map[string]any{"data": data}
		default:
			return nil, fmt.Errorf("unexpected fixture request %s", req.URL.Path)
		}
		b, e := json.Marshal(body)
		if e != nil {
			return nil, e
		}
		return &http.Response{Request: req, StatusCode: 200, Header: head, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
	})}}).OrgExpansionClient()
	if client.WithOrgBackingPrefetch(ctx).Value(backingPrefetchKey{}) != nil {
		t.Fatal("prefetch without observed headroom")
	}
	if _, e := client.GetIssue(ctx, "fixture", "repo", 1, nil); e != nil {
		t.Fatal(e)
	}
	if e := client.RunOrgContentTurn(ctx, func(call context.Context) error {
		_, e := client.UpdatedNumbers(call, "fixture", "repo", "issues", "", time.Time{})
		return e
	}); e != nil {
		t.Fatal(e)
	}
	admitted := client.WithOrgBackingPrefetch(ctx)
	if admitted.Value(backingPrefetchKey{}) == nil {
		_, _, _, d := client.OrgExpansionDecision(time.Now())
		t.Fatal("genuine fixture evidence did not fund local turn", d)
	}
	active.Store(true)
	numbers := []int{1}
	if mode == "rest_throttle" {
		numbers = append(numbers, 2)
	}
	batch, prefetch, e := client.FetchOrgHistoryWithBacking(admitted, "fixture", "repo", numbers, nil)
	if mode == "rest_throttle" {
		if prefetch.Err == nil || !IsRateLimited(prefetch.Err) || OrgProviderRetryAt(prefetch.Err, time.Now()).IsZero() || secondGraph.Load() != 0 || !drainingSawCancel.Load() || len(batch.Items) != 0 {
			t.Fatal("lost REST throttle or issued later graph content", e, prefetch.Err, secondGraph.Load())
		}
		return
	}
	if mode == "credential_rotation" {
		if e != nil || prefetch.Err != nil || len(prefetch.Rows) != 0 || len(batch.Items) != 1 || reads.Load() != 1 || !rotated.Load() {
			t.Fatal("old REST receipt reused across credential rotation", e, prefetch.Err, len(prefetch.Rows), len(batch.Items), reads.Load())
		}
		return
	}
	if e != nil || prefetch.Err != nil || len(batch.Items) != 1 || len(prefetch.Rows) != 1 || reads.Load() != 1 {
		t.Fatal(e, prefetch.Err, len(batch.Items), len(prefetch.Rows), reads.Load())
	}
	match, e := MatchOrgPrefetchedBacking(prefetch.Rows[0], batch.Items[0].Thread)
	if e != nil || !match {
		t.Fatal("ordinary identity/time did not match", e, prefetch.Rows[0]["updated_at"], batch.Items[0].Thread["updated_at"])
	}
	prefetch.Rows[0]["updated_at"] = "2026-01-01T00:00:00Z"
	match, e = MatchOrgPrefetchedBacking(prefetch.Rows[0], batch.Items[0].Thread)
	if match || e != nil {
		t.Fatal("stale speculative identity adopted", e)
	}
	prefetch.Rows[0]["node_id"] = "PR_moved"
	_, e = MatchOrgPrefetchedBacking(prefetch.Rows[0], batch.Items[0].Thread)
	if !IsOrgIdentityError(e) {
		t.Fatal("replacement node accepted", e)
	}
	_, again, e := client.FetchOrgHistoryWithBacking(admitted, "fixture", "repo", []int{1}, nil)
	if e != nil || len(again.Rows) != 0 || reads.Load() != 1 {
		t.Fatal("spent authorization reused", e, again)
	}
}
func TestOptionalBackingCancellationPreservesOtherFailures(t *testing.T) {
	if !optionalBackingFailure(errors.Join(context.Canceled, errPrefetchCredentialChanged)) {
		t.Fatal("optional cancellation prevented ordinary fallback")
	}
	for _, failure := range []error{errOrgIdentity, &RateLimitReserveError{}, &RequestError{Status: 429}, errors.New("failed provider check")} {
		if optionalBackingFailure(errors.Join(context.Canceled, failure)) {
			t.Fatal("independent provider failure treated as optional", failure)
		}
	}
}
