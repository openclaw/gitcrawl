package github

import (
	"context"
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

func TestOrgHistoryPairOverlapsRESTWithGuardedGraphQL(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	ctx = WithOrgID(ctx, 42)
	ctx, m := WithOrgQuotaMeter(ctx)
	_ = m
	graphStarted, restStarted := make(chan struct{}), make(chan struct{})
	var graphOnce, restOnce sync.Once
	var active atomic.Bool
	var used atomic.Int32
	credited := make(chan struct{})
	deniedCalls := atomic.Int32{}
	reset := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	var identityCase atomic.Bool
	reached := make(chan struct{})
	var reachedOnce sync.Once
	newClient := func() *Client {
		return New(Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
			h := http.Header{}
			h.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			body := "{}"
			if identityCase.Load() && strings.HasPrefix(req.URL.Path, "/repos/a/c/issues/") {
				reachedOnce.Do(func() { close(reached) })
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			switch req.URL.Path {
			case "/rate_limit":
				body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19001,"reset":%d}}}`, reset.Unix())
			case "/repos/a/b/issues/1", "/repos/a/c/issues/1":
				h.Set("X-Ratelimit-Resource", "core")
				h.Set("X-Ratelimit-Limit", "20000")
				h.Set("X-Ratelimit-Remaining", "19000")
				h.Set("X-Ratelimit-Reset", fmt.Sprint(reset.Unix()))
				if active.Load() {
					restOnce.Do(func() { close(restStarted) })
					select {
					case <-graphStarted:
						time.Sleep(8 * time.Millisecond)
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}
			case "/graphql":
				raw, _ := io.ReadAll(req.Body)
				fields := ""
				if strings.Contains(string(raw), "repository(") {
					fields = "," + productiveRepositoryJSON
					if active.Load() {
						graphOnce.Do(func() { close(graphStarted) })
						select {
						case <-restStarted:
							time.Sleep(8 * time.Millisecond)
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
					}
				}
				balance := 18000
				if active.Load() && fields != "" {
					balance = 9999
					if strings.Contains(string(raw), `"repo":"c"`) {
						deniedCalls.Add(1)
					}
				}
				body = fmt.Sprintf(`{"data":{"rateLimit":{"cost":1,"limit":20000,"remaining":%d,"resetAt":%q}%s}}`, balance, reset.Format(time.RFC3339), fields)
			default:
				return nil, fmt.Errorf("unexpected request path")
			}
			return &http.Response{Request: req, StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}}).OrgExpansionClient()
	}
	c := newClient()
	if _, e := c.GetIssue(ctx, "a", "b", 1, nil); e != nil {
		t.Fatal(e)
	}
	if e := productiveDiscovery(c, ctx); e != nil {
		t.Fatal(e)
	}
	other := OrgRepository{ID: 2, NodeID: "R2", FullName: "a/c"}
	if _, _, yes, d := c.OrgExpansionDecision(time.Now()); !yes {
		t.Fatal("unfunded fixture", d)
	}
	active.Store(true)
	var wire OrgHistoryPairMetrics
	err := c.RunOrgHistoryPair(ctx, [2]OrgRepository{productiveRepo, other}, &wire, func(x context.Context, child *Client, r OrgRepository, i int) error {
		used.Add(1)
		if child.reserve.orgConcurrentSiblings != 4 || !child.reserve.orgHalfWindow || child.historyPairGraph == nil {
			return fmt.Errorf("missing scoped sibling admission")
		}
		if i == 0 {
			_, e := child.UpdatedNumbers(x, "a", "b", "issues", "", time.Time{})
			close(credited)
			return e
		}
		_, e := child.GetIssue(x, "a", "c", 1, nil)
		if e != nil {
			return e
		}
		select {
		case <-credited:
		case <-x.Done():
			return x.Err()
		}
		_, e = child.UpdatedNumbers(x, "a", "c", "issues", "", time.Time{})
		var low *RateLimitReserveError
		if !errors.As(e, &low) {
			return fmt.Errorf("sibling did not retain lower settled GraphQL limit: %v", e)
		}
		return nil
	})
	if err != nil || used.Load() != 2 {
		t.Fatal("pair", used.Load(), err)
	}
	if wire.OverlapMS < 1 || wire.ContentOverlapMS < 1 || min(wire.CoreHeadroom, wire.GraphQLHeadroom) < 128 {
		t.Fatal("missing real cross-repo wire observation", wire)
	}
	if deniedCalls.Load() != 0 {
		t.Fatal("overspent sibling GraphQL floor")
	}
	active.Store(false)
	var low *RateLimitReserveError
	if e := productiveDiscovery(c, ctx); !errors.As(e, &low) {
		t.Fatal("ordinary owner forgot actual reported GraphQL balance", e)
	}
	if _, _, yes, _ := c.OrgExpansionDecision(time.Now()); yes {
		t.Fatal("unconfirmed combined planning credit")
	}
	// A denied actor must never be introduced as another repository's
	// transport cause. This sibling is inside the real grouped REST helper.
	c = newClient()
	if _, e := c.GetIssue(ctx, "a", "b", 1, nil); e != nil {
		t.Fatal(e)
	}
	if e := productiveDiscovery(c, ctx); e != nil {
		t.Fatal(e)
	}
	identityCase.Store(true)
	var otherErr error
	err = c.RunOrgHistoryPair(ctx, [2]OrgRepository{productiveRepo, other}, nil, func(x context.Context, child *Client, r OrgRepository, i int) error {
		if i == 0 {
			select {
			case <-reached:
				return errOrgIdentity
			case <-x.Done():
				return x.Err()
			}
		}
		_, e := child.GetOrgBackingIssueGroup(x, "a", "c", []OrgBackingMember{{Number: 1, NodeID: "I1"}, {Number: 2, NodeID: "I2"}})
		otherErr = e
		return e
	})
	if !errors.Is(err, errOrgIdentity) || errors.Is(otherErr, errOrgIdentity) || !errors.Is(otherErr, context.Canceled) {
		t.Fatal("sibling inherited another repository's denial", err, otherErr)
	}

}
