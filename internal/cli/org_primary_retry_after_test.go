//go:build darwin || linux

package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestOrgPrimaryRetryAfterBlocksQueuedActorAndRestart(t *testing.T) {
	ctx := t.Context()
	f := newDispatchPoll(t, 0)
	healthy := f.c
	until := time.Now().UTC().Add(3 * time.Hour).Truncate(time.Second)
	var probes, rejected, unexpected atomic.Int32
	f.c = gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/rate_limit":
			probes.Add(1)
			return f.RoundTrip(req)
		case "/repos/" + sliceRepo.FullName:
			rejected.Add(1)
			return &http.Response{Request: req, StatusCode: 503, Header: http.Header{"Retry-After": {until.Format(http.TimeFormat)}}, Body: io.NopCloser(strings.NewReader(""))}, nil
		default:
			unexpected.Add(1)
			return nil, errors.New("unexpected probe or content request")
		}
	})}})
	actor := func(w *orgWatch, s *store.Store) error {
		bound := gh.WithOrgActors(context.WithValue(ctx, orgActorFenceKey{}, w), w.allowActor)
		return collectAnalyticsActors(bound, s, f.c.OrgExpansionClient(), []string{"N1"}, true)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	holder := make(chan error, 1)
	go func() {
		holder <- f.w.dispatchExpansion(ctx, f.s, func() error { close(entered); <-release; return nil })
	}()
	<-entered
	actorDone, pollDone := make(chan error, 1), make(chan error, 1)
	go func() { actorDone <- actor(f.w, f.s) }()
	go func() { pollDone <- f.poll() }()
	// Don't release the occupied slot until the primary response has made
	// its deadline visible to a worker queued ahead of its publisher.
	deadline := time.Now().Add(3 * time.Second)
	for {
		f.w.retryMu.Lock()
		noted := f.w.pendingRetry.Equal(until)
		f.w.retryMu.Unlock()
		if noted || time.Now().After(deadline) {
			close(release)
			if !noted {
				t.Error("flagship did not announce its provider deadline")
			}
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := <-holder; err != nil {
		t.Fatal(err)
	}
	actorErr, pollErr := <-actorDone, <-pollDone
	if !errors.Is(actorErr, errOrgCooldown) || !gh.OrgRetryAt(pollErr, time.Now()).Equal(until) || probes.Load() != 1 || rejected.Load() != 1 || unexpected.Load() != 0 {
		t.Fatalf("actor=%v poll=%v probes=%d confirmations=%d unexpected=%d", actorErr, pollErr, probes.Load(), rejected.Load(), unexpected.Load())
	}
	f.noExpansion()
	const key = "org_watch_expansion_not_before_v1:example"
	if got := f.state(key); got != until.Format(time.RFC3339Nano) {
		t.Fatal("wrong persisted provider deadline:", got)
	}
	// A later, shorter flagship throttle must not reduce the restart floor.
	short := &gh.RequestError{Status: 429, Headers: http.Header{"Retry-After": {"60"}}}
	if !f.w.notePrimaryThrottle(short) {
		t.Fatal("shorter provider throttle not recognized")
	}
	if got := f.w.flushPrimaryThrottle(ctx, f.s, short); got != short {
		t.Fatal(got)
	}
	path := f.s.Path()
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := &orgWatch{org: "example", orgID: 42, primary: sliceRepo.FullName}
	w.set(f.w.current)
	if at, err := w.expansionDeadline(ctx, s); err != nil || !at.Equal(until) {
		t.Fatal("restart deadline:", at, err)
	}
	if e := actor(w, s); !errors.Is(e, errOrgCooldown) || unexpected.Load() != 0 {
		t.Fatal("restart actor escaped:", e)
	}
	// Refresh the restarted watch's legitimate grants, then run a healthy
	// flagship poll. It may capture the primary but must send no peer probe.
	prepareTestGrantFence(t, w, s)
	if _, err := w.reconcile(ctx, s, []gh.OrgRepository{sliceRepo, pollPeer}, time.Now()); err != nil {
		t.Fatal(err)
	}
	f.s, f.w, f.c = s, w, healthy
	if err := f.poll(); !errors.Is(err, errOrgCooldown) || !strings.Contains(f.log.String(), `"github_update_complete"`) {
		t.Fatalf("restart poll: %v %s", err, &f.log)
	}
	f.noExpansion()
}

func TestOrgPrimaryRetryAfterJoinedReserveAndStorageFailure(t *testing.T) {
	ctx := t.Context()
	f := newDispatchPoll(t, 0)
	now := time.Now().UTC().Truncate(time.Second)
	reserve := &gh.RateLimitReserveError{RateLimit: gh.RateLimitSnapshot{ResetAt: now.Add(24 * time.Hour)}}
	local := fmt.Errorf("local: %w", errors.Join(reserve, errors.New("independent failure")))
	if f.w.notePrimaryThrottle(local) || f.state("org_watch_expansion_not_before_v1:example") != "" {
		t.Fatal("local reserve published")
	}
	at := now.Add(2 * time.Hour)
	throttle := &gh.RequestError{Status: 429, Headers: http.Header{"Retry-After": {at.Format(http.TimeFormat)}}}
	cause := fmt.Errorf("cycle: %w", errors.Join(local, errors.Join(&gh.RequestError{Status: 404}, throttle)))
	const legacy = "org_watch_actors_not_before_v1:example"
	if err := f.s.SetAnalyticsState(ctx, legacy, "invalid"); err != nil {
		t.Fatal(err)
	}
	if !f.w.notePrimaryThrottle(cause) {
		t.Fatal("nested provider throttle not recognized")
	}
	if err := f.w.flushPrimaryThrottle(ctx, f.s, cause); !errors.Is(err, errOrgCooldownStorage) || !errors.Is(err, cause) {
		t.Fatal("lost cause or storage error:", err)
	}
	try := func() error {
		return f.w.dispatchExpansion(ctx, f.s, func() error { t.Fatal("sent during cooldown"); return nil })
	}
	if err := try(); !errors.Is(err, errOrgCooldownStorage) {
		t.Fatal(err)
	}
	if err := f.s.SetAnalyticsState(ctx, legacy, ""); err != nil {
		t.Fatal(err)
	}
	if err := try(); !errors.Is(err, errOrgCooldown) {
		t.Fatal(err)
	}
	if got, err := f.w.expansionDeadline(ctx, f.s); !got.Equal(at) || err != nil {
		t.Fatal("wrong recovered deadline:", got, err)
	}
}
