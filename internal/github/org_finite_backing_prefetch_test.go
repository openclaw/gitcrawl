package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiniteReservedBackingWavesOverlapSameGraphAndKeepAcceptedPrefix(t *testing.T) {
	for _, mode := range []string{"all", "local-preemption", "throttle"} {
		t.Run(mode, func(t *testing.T) {
			ctx, owner := WithOrgFiniteProvider(t.Context(), nil)
			ctx, stop := context.WithTimeout(ctx, 20*time.Second)
			defer stop()
			ctx = WithOrgID(WithOrgRepository(ctx, orgGuardWant), 99)
			now := time.Now()
			permit := &finitePermit{scope: sha256.Sum256([]byte("ghs_fixture")), from: now.Add(-time.Second), until: now.Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
			ctx = context.WithValue(ctx, finitePermitKey{}, permit)
			graphActive, restReady := make(chan struct{}), make(chan struct{})
			var graphOnce, readyOnce sync.Once
			var active, peak, bodies, total, issued atomic.Int32
			reset := now.Add(time.Hour).Truncate(time.Second)
			tr := publicOrgTransport(func(req *http.Request) (*http.Response, error) {
				head := http.Header{}
				head.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				head.Set("X-Github-Request-Id", fmt.Sprintf("ABCD:3:E:0:%X", total.Add(1)))
				var body any
				switch req.URL.Path {
				case "/rate_limit":
					body = map[string]any{"resources": map[string]any{"core": map[string]any{"limit": 20000, "remaining": 19000, "reset": reset.Unix()}, "graphql": map[string]any{"limit": 20000, "remaining": 19000, "reset": reset.Unix()}}}
				case "/graphql":
					var origin graphqlEnvelope
					if e := json.NewDecoder(req.Body).Decode(&origin); e != nil {
						return nil, e
					}
					data := map[string]any{"rateLimit": map[string]any{"cost": 1, "remaining": 19000, "limit": 20000, "resetAt": reset.Format(time.RFC3339)}}
					if strings.Contains(origin.Query, "issueOrPullRequest") {
						graphOnce.Do(func() { close(graphActive) })
						if mode == "throttle" {
							<-req.Context().Done()
							return nil, req.Context().Err()
						}
						select {
						case <-restReady:
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
						root := orgGuardRepo()
						root["owner"] = map[string]any{"__typename": "Organization", "databaseId": 99, "login": "fixture"}
						for n := 1; n <= 16; n++ {
							node := orgGuardNode()
							node["number"] = n
							node["id"] = fmt.Sprint("PR_", n)
							node["fullDatabaseId"] = 200 + n
							root[fmt.Sprint("n", n-1)] = node
						}
						data["repository"] = root
					}
					body = map[string]any{"data": data}
				default:
					n, e := strconv.Atoi(strings.TrimPrefix(req.URL.Path, "/repos/fixture/repo/issues/"))
					if e != nil || n < 1 || n > 16 {
						return nil, fmt.Errorf("unexpected route")
					}
					issued.Add(1)
					count := active.Add(1)
					defer active.Add(-1)
					for x := peak.Load(); count > x; x = peak.Load() {
						if peak.CompareAndSwap(x, count) {
							break
						}
					}
					select {
					case <-graphActive:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
					if n == 13 && mode == "local-preemption" {
						readyOnce.Do(func() { close(restReady) })
						return nil, errors.Join(ErrFiniteProviderYield, context.Canceled)
					}
					if n == 13 && mode == "throttle" {
						head.Set("Retry-After", "22")
						return &http.Response{StatusCode: 429, Request: req, Header: head, Body: io.NopCloser(strings.NewReader("{}"))}, nil
					}
					if bodies.Add(1) == 16 {
						readyOnce.Do(func() { close(restReady) })
					}
					head.Set("X-Ratelimit-Resource", "core")
					head.Set("X-Ratelimit-Limit", "20000")
					head.Set("X-Ratelimit-Remaining", "18999")
					head.Set("X-Ratelimit-Reset", fmt.Sprint(reset.Unix()))
					body = map[string]any{"id": 300 + n, "number": n, "node_id": fmt.Sprint("PR_", n), "repository_url": "https://api.github.com/repos/fixture/repo", "pull_request": map[string]string{"url": fmt.Sprintf("https://api.github.com/repos/fixture/repo/pulls/%d", n)}, "updated_at": "2026-01-02T00:00:00Z"}
				}
				b, e := json.Marshal(body)
				return &http.Response{StatusCode: 200, Request: req, Header: head, Body: io.NopCloser(bytes.NewReader(b))}, e
			})
			c := New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: tr}}).OrgExpansionClient()
			nums := make([]int, 16)
			for i := range nums {
				nums[i] = i + 1
			}
			admitted := c.WithFiniteBackingPrefetch(ctx, nums)
			if admitted.Value(backingPrefetchKey{}) == nil {
				t.Fatal("verified finite reservation refused")
			}
			batch, captured, e := c.FetchOrgHistoryWithBacking(admitted, "fixture", "repo", nums, nil)
			if captured.Attempted != int(issued.Load()) {
				t.Fatal("reported attempt count differs from actual backing dispatches", captured.Attempted, issued.Load())
			}
			if peak.Load() > 4 || peak.Load() < 1 {
				t.Fatal("REST wire cap", peak.Load())
			}
			if mode == "throttle" {
				if !IsRateLimited(captured.Err) || OrgProviderRetryAt(captured.Err, time.Now()).IsZero() || len(batch.Items) != 0 {
					t.Fatal("lost real provider throttle", e, captured.Err)
				}
				return
			}
			if e != nil || captured.Err != nil || len(batch.Items) != 16 {
				t.Fatal("graph incomplete", e, captured.Err, len(batch.Items), owner.Metrics())
			}
			want := 16
			if mode == "local-preemption" {
				want = 12
				if captured.Attempted < 13 || captured.Attempted > 16 {
					t.Fatal(captured.Attempted)
				}
			}
			if len(captured.Rows) < want {
				t.Fatal("previous successful wave disappeared", len(captured.Rows), want)
			}
			for i := 0; i < want; i++ {
				ok, e := MatchOrgPrefetchedBacking(captured.Rows[i], batch.Items[i].Thread)
				if e != nil || !ok {
					t.Fatal("incorrect source binding", i, ok, e, captured.Rows[i])
				}
			}
			if mode == "all" && captured.Attempted != 16 {
				t.Fatal(captured.Attempted)
			}
			if mode == "local-preemption" && captured.Rows[12] != nil {
				t.Fatal("preempted parent treated as acquired")
			}
		})
	}
}

func TestFiniteBackingAdmissionBindsOriginalNumbersAndBudget(t *testing.T) {
	ctx, _ := WithOrgFiniteProvider(t.Context(), nil)
	ctx, stop := context.WithTimeout(WithOrgID(WithOrgRepository(ctx, orgGuardWant), 99), time.Minute)
	defer stop()
	p := &finitePermit{scope: sha256.Sum256([]byte("fixture")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	base := context.WithValue(ctx, finitePermitKey{}, p)
	c := New(Options{TokenProvider: func(context.Context) (string, error) {
		t.Fatal("unadmitted payload reached credential selection")
		return "", nil
	}}).OrgExpansionClient()
	nums := []int{1, 2, 3, 4, 5, 6}
	if c.WithFiniteBackingPrefetch(ctx, nums).Value(backingPrefetchKey{}) != nil || c.WithFiniteBackingPrefetch(base, nums[:4]).Value(backingPrefetchKey{}) != nil {
		t.Fatal("unfunded or small selection")
	}
	good := c.WithFiniteBackingPrefetch(base, nums)
	if good.Value(backingPrefetchKey{}) == nil {
		t.Fatal("valid selection rejected")
	}
	nums[0] = 8
	_, _, e := c.FetchOrgHistoryWithBacking(good, "fixture", "repo", nums, nil)
	if !errors.Is(e, ErrFiniteProviderUnavailable) || IsOrgIdentityError(e) {
		t.Fatal("changed local selection fetched or withdrew remote scope", e)
	}
	bound := good.Value(backingPrefetchKey{}).(*backingPrefetchAdmission)
	bound.used.Store(true)
	bound.until = time.Now().Add(time.Second)
	if _, _, e = c.FetchOrgHistoryWithBacking(good, "fixture", "repo", nums, nil); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("fallback bypassed the finite number binding", e)
	}
	if _, _, e = c.FetchOrgHistoryWithBacking(good, "fixture", "other", bound.finiteParents, nil); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("fallback bypassed the finite repository binding", e)
	}
	p.graph = 4
	if c.WithFiniteBackingPrefetch(base, nums).Value(backingPrefetchKey{}) != nil {
		t.Fatal("uncertified graph cost")
	}
	p.graph = 1000
	p.until = time.Now().Add(5 * time.Second)
	if c.WithFiniteBackingPrefetch(base, nums).Value(backingPrefetchKey{}) != nil {
		t.Fatal("short permit")
	}
}
