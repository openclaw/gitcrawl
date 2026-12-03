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
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

func TestOrgPrimaryFenceJoinsBeforeReturning(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.db")
	s := sliceArchive(t, path)
	defer s.Close()
	a := New()
	a.configPath = writeDoctorTestConfig(t, dir, path)
	a.Stderr = io.Discard
	provider := analyticsProvider(func(context.Context) (string, error) { return "ghs_fixture", nil })
	ctx, stop := context.WithTimeout(context.WithValue(t.Context(), orgCredentialKey{}, provider), 16*time.Second)
	defer stop()
	w := &orgWatch{org: "example", orgID: 10, primary: sliceRepo.FullName}
	prepareTestGrantFence(t, w, s)
	now := time.Now().UTC()
	if err := w.storeSnapshot(ctx, s, orgPublicSnapshot{Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(sliceRepo), "public", "installation"}}}); err != nil {
		t.Fatal(err)
	}
	for key, v := range map[string]string{"independent_lanes:" + sliceRepo.FullName: "1", "through:" + sliceRepo.FullName + ":issues": sliceOld} {
		if err := s.SetAnalyticsState(ctx, key, v); err != nil {
			t.Fatal(err)
		}
	}
	// Eight concurrent two-item batches. Only the first may finish; that
	// frees a slot for batch nine. Batch two splits, then its first singleton
	// denies the root. Seven peers hang until cancellation, one deliberately
	// returning valid content *after* the durable grant withdrawal.
	firstNine := make(chan struct{})
	var entered atomic.Int32
	var draining atomic.Bool
	var late atomic.Int32
	alias := regexp.MustCompile(`n\d+: issueOrPullRequest\(number:(\d+)\)`)
	original := http.DefaultTransport
	defer func() { http.DefaultTransport = original }()
	http.DefaultTransport = orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
		f := &sliceFixture{t: t}
		if req.URL.Path != "/graphql" {
			return f.RoundTrip(req)
		}
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(raw))
		var payload struct{ Query string }
		if err = json.Unmarshal(raw, &payload); err != nil {
			return nil, err
		}
		respond := func(v any) (*http.Response, error) {
			b, e := json.Marshal(v)
			return &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(b))}, e
		}
		if strings.Contains(payload.Query, "orderBy:") {
			rows := []any{}
			for n := 1; n <= 26; n++ {
				rows = append(rows, map[string]any{"number": n, "updatedAt": sliceOld})
			}
			r := sliceRepoGraph()
			r["issues"] = sliceConnection(rows)
			return respond(map[string]any{"data": map[string]any{"repository": r, "rateLimit": map[string]any{"cost": 1, "remaining": 19000, "resetAt": "2099-01-01T00:00:00Z"}}})
		}
		ids := alias.FindAllStringSubmatch(payload.Query, -1)
		if len(ids) == 0 {
			return f.RoundTrip(req)
		}
		n, _ := strconv.Atoi(ids[0][1])
		if len(ids) == 2 && entered.Add(1) == 9 {
			close(firstNine)
		}
		switch {
		case n == 1:
			return f.RoundTrip(req)
		case n == 3 && len(ids) == 2:
			f.poison = 3
			f.fault = "null"
			return f.RoundTrip(req)
		case n == 3:
			select {
			case <-firstNine:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return respond(map[string]any{"errors": []any{map[string]any{"type": "FORBIDDEN", "path": []string{"repository"}}}})
		case n == 4 || n > 17:
			late.Add(1)
			return nil, fmt.Errorf("unexpected admission %d", n)
		default:
			<-req.Context().Done()
			if n == 5 {
				// Do not release this response until the durable allowlist and
				// in-memory actor gate have both withdrawn this repository.
				for ctx.Err() == nil {
					raw, e := s.AnalyticsState(ctx, "org_watch_public_v1:example")
					var snap orgPublicSnapshot
					if e == nil && json.Unmarshal([]byte(raw), &snap) == nil && len(snap.Repositories) == 0 && !w.allowActor(sliceRepo.NodeID, sliceRepo.FullName) {
						draining.Store(true)
						return f.RoundTrip(req)
					}
					time.Sleep(time.Millisecond)
				}
			}
			return nil, req.Context().Err()
		}
	})
	c := gh.New(gh.Options{TokenProvider: provider, RateLimitReserve: analyticsCoreReserve})
	err, confirmationErr := a.orgPrimaryCycle(ctx, s, c, w, sliceRepo, "example", "project")
	if !gh.IsOrgIdentityError(err) || !gh.IsOrgIdentityError(confirmationErr) || ctx.Err() != nil || !draining.Load() || late.Load() != 0 || entered.Load() != 9 {
		t.Fatalf("err=%v timeout=%v draining=%t late=%d batches=%d", err, ctx.Err(), draining.Load(), late.Load(), entered.Load())
	}
	for q, want := range map[string]int{
		"select count(*) from threads": 2,
		"select count(*) from analytics_fetch_attempts where number in (1,2) and status='success'":        2,
		"select count(*) from analytics_fetch_attempts where number between 5 and 18 and status='failed'": 14,
		"select count(*) from analytics_fetch_attempts where number>18":                                   0,
		"select count(*) from analytics_fetch_attempts where number=3 and status='failed'":                2,
	} {
		if got := sliceCount(t, s, q); got != want {
			t.Errorf("%s = %d, want %d", q, got, want)
		}
	}
}

func TestOrgPrimaryNullChildIsRetryNotRevocation(t *testing.T) {
	for _, op := range []string{"graphql_history", "review_state"} {
		t.Run(op, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "archive.db")
			s := sliceArchive(t, path)
			defer s.Close()
			a := New()
			a.Stderr = io.Discard
			a.configPath = writeDoctorTestConfig(t, dir, path)
			f := &sliceFixture{t: t, poison: 8, fault: "null"}
			original := http.DefaultTransport
			defer func() { http.DefaultTransport = original }()
			http.DefaultTransport = f
			ctx := context.WithValue(t.Context(), orgCredentialKey{}, analyticsProvider(func(context.Context) (string, error) { return "ghs_fixture", nil }))
			ctx = gh.WithOrgRepository(ctx, sliceRepo)
			var revoked atomic.Bool
			ctx = gh.WithOrgDenialHandler(ctx, func(error) { revoked.Store(true) })
			if err := a.analyticsNumbers(ctx, s, "example", "project", []int{8}, false, op); err != nil || revoked.Load() {
				t.Fatalf("err=%v revoked=%t", err, revoked.Load())
			}
			if sliceCount(t, s, `select count(*) from analytics_retries r join analytics_fetch_attempts a on a.id=r.last_attempt_id where r.number=8 and r.resolved_at is null and a.error_class='missing_item'`) != 1 || sliceCount(t, s, `select count(*) from threads`) != 0 {
				t.Fatal("missing item was not isolated as retry debt")
			}
		})
	}
}
