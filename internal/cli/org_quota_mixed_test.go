package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestOrgMixedThrottleBlocksQueuedWorkerAndRestart(t *testing.T) {
	for _, first := range []string{"actors", "history"} {
		t.Run(first, func(t *testing.T) {
			ctx := t.Context()
			db := filepath.Join(t.TempDir(), "org.db")
			s, err := store.Open(ctx, db)
			if err != nil {
				t.Fatal(err)
			}
			w := &orgWatch{org: "test", orgID: 42}
			r := gh.OrgRepository{ID: 9, NodeID: "R9", FullName: "test/repo"}
			at := time.Now().UTC()
			until := at.Add(3 * time.Hour).Truncate(time.Second)
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			c := gh.New(gh.Options{Token: "fixture", HTTPClient: &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
				n := calls.Add(1)
				b, _ := io.ReadAll(req.Body)
				probe := !strings.Contains(string(b), "nodes(ids:") && !strings.Contains(string(b), "repository(owner:")
				status := 200
				h := http.Header{}
				body := fmt.Sprintf(`{"data":{"rateLimit":{"cost":1,"limit":10000,"remaining":9000,"resetAt":%q}}}`, until.Format(time.RFC3339))
				if !probe && n == 2 {
					close(entered)
					<-release
					status = 429
					h.Set("Retry-After", until.Format(http.TimeFormat))
					body = "private content"
				} else if !probe {
					return nil, errors.New("unexpected content request")
				}
				return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
			})}}).OrgExpansionClient()
			snap := orgPublicSnapshot{Generation: "1", Complete: true, Observed: at.Format(time.RFC3339Nano), Expires: at.Add(orgFreshness).Format(time.RFC3339Nano), Repositories: []orgGrant{{orgBinding: binding(r)}}}
			w.set(snap)
			actor := func() error {
				return collectAnalyticsActors(gh.WithOrgActors(context.WithValue(ctx, orgActorFenceKey{}, w), w.allowActor), s, c, []string{"N1", "N2"}, true)
			}
			history := func() error {
				return w.runSelected(ctx, ctx, s, r, func(bound context.Context) error {
					_, e := c.UpdatedNumbers(bound, "test", "repo", "issues", "", time.Time{})
					return e
				})
			}
			send, queued := actor, history
			if first == "history" {
				send, queued = history, actor
			}
			a, b := make(chan error, 1), make(chan error, 1)
			go func() { a <- send() }()
			select {
			case <-entered:
			case err := <-a:
				t.Fatal("first request not sent", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out awaiting content")
			}
			start := make(chan struct{})
			go func() { close(start); b <- queued() }()
			<-start
			close(release)
			if err := <-a; !gh.IsRateLimited(err) || !errors.Is(err, errOrgCooldown) {
				t.Fatal("throttle lost", err)
			}
			if err := <-b; !errors.Is(err, errOrgCooldown) || calls.Load() != 2 {
				t.Fatal("queued request passed guard", err, calls.Load())
			}
			if got, err := orgNotBefore(ctx, s, "org_watch_expansion_not_before_v1:test"); err != nil || !got.Equal(until) {
				t.Fatal("deadline not persisted", got, err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = store.Open(ctx, db)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			w = &orgWatch{org: "test", orgID: 42}
			w.set(snap)
			for _, run := range []func() error{actor, history} {
				if err := run(); !errors.Is(err, errOrgCooldown) || calls.Load() != 2 {
					t.Fatal("restart sent probe/content", err, calls.Load())
				}
			}
		})
	}
}

func TestOrgMixedCooldownHonorsLongestExistingDeadline(t *testing.T) {
	ctx := t.Context()
	s, err := store.Open(ctx, filepath.Join(t.TempDir(), "org.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := orgWatch{org: "test"}
	later := time.Now().UTC().Add(4 * time.Hour)
	for _, key := range []string{"org_watch_actors_not_before_v1:test", "org_watch_expansion_not_before_v1:test"} {
		if err := s.SetAnalyticsState(ctx, key, later.Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
		w.pendingRetry = later.Add(-time.Hour)
		if err := w.persistExpansionDeadline(ctx, s); err != nil {
			t.Fatal(err)
		}
		at, err := w.expansionDeadline(ctx, s)
		if err != nil || !at.Equal(later) {
			t.Fatal("shortened deadline", at, err)
		}
		if err := s.SetAnalyticsState(ctx, key, ""); err != nil {
			t.Fatal(err)
		}
	}
}
