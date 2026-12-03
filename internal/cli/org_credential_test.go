package cli

import (
	"context"
	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestOrgCredentialPreflight(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("token command unsupported")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "helper")
	marker := filepath.Join(dir, "called")
	t.Setenv("GITCRAWL_HELPER_MARKER", marker)
	if err := os.WriteFile(path, []byte("#!/bin/sh\nprintf x >> \"$GITCRAWL_HELPER_MARKER\"\nprintf ghp_fixture\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GITHUB_BASE_URL", "")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://custom.invalid")
	a := New()
	a.githubTokenCommand = &path
	for _, args := range [][]string{{"openclaw/repo", "--org-watch", "--watch", "--enrich"}, {"openclaw/repo", "--org-census"}} {
		if releaseNotificationAllowed(append([]string{"analytics"}, args...)) {
			t.Fatal("unrelated release dispatch enabled")
		}
		if err := a.runAnalytics(context.Background(), args); err == nil || !strings.Contains(err.Error(), "api.github.com") {
			t.Fatalf("unsafe origin: %v", err)
		}
	}
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "")
	if err := a.runAnalytics(context.Background(), []string{"openclaw/repo", "--org-watch", "--once", "--enrich"}); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("once/enrich was not rejected: %v", err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("helper ran before argument/origin policy")
	}
	if err := a.runAnalytics(context.Background(), []string{"openclaw/repo", "--org-watch", "--watch", "--enrich"}); err == nil || !strings.Contains(err.Error(), "installation token") || strings.Contains(err.Error(), "ghp_") {
		t.Fatalf("initial credential not denied: %v", err)
	}
	if calls, err := os.ReadFile(marker); err != nil || string(calls) != "x" {
		t.Fatal("initial helper resolution count", len(calls), err)
	}
}

type orgCredentialTransport func(*http.Request) (*http.Response, error)

func (f orgCredentialTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOrgCredentialGuardsEveryClientRotation(t *testing.T) {
	at := time.Now()
	token := "ghs_initial"
	calls := 0
	provider := cachedAnalyticsProvider(func(context.Context) (string, error) { calls++; return token, nil }, true, func() time.Time { return at })
	ctx := context.WithValue(context.Background(), orgCredentialKey{}, provider)
	a := New()
	a.observedGitHubToken = "ghp_stale"
	a.analyticsTokenProvider = func(context.Context) (string, error) { t.Fatal("used ambient provider"); return "", nil }
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://changed.invalid")
	if _, err := provider(ctx); err != nil {
		t.Fatal(err)
	}
	var workers []*gh.Client
	sent := 0
	for i := 0; i < 3; i++ {
		opts := a.analyticsOptions(ctx, config.Config{})
		if opts.Token != "" || opts.BaseURL != "https://api.github.com" {
			t.Fatal("worker has fallback or custom origin")
		}
		opts.RateLimitReserve = 0
		opts.RateLimit = nil
		opts.HTTPClient = &http.Client{Transport: orgCredentialTransport(func(r *http.Request) (*http.Response, error) {
			sent++
			if r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer "+token {
				t.Fatal("wrong credential or origin")
			}
			return &http.Response{Request: r, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"data":{"nodes":[{"id":"node"}]}}`))}, nil
		})}
		workers = append(workers, gh.New(opts))
	}
	run := func(ok bool) {
		t.Helper()
		for _, c := range workers {
			_, err := c.AnalyticsNodes(ctx, []string{"node"}, true)
			if (err == nil) != ok {
				t.Fatal("unexpected result", err)
			}
		}
	}
	run(true)
	if sent != 3 || calls != 1 {
		t.Fatal("initial shared resolution", sent, calls)
	}
	at = at.Add(time.Hour)
	token = "ghp_rotated"
	run(false)
	if sent != 3 {
		t.Fatal("rotated PAT was dispatched")
	}
	token = "ghs_recovered"
	run(true)
	if sent != 6 || calls != 5 {
		t.Fatal("safe rotation did not recover", sent, calls)
	}
}

func TestOrgActorNoDispatchWithoutGrant(t *testing.T) {
	for _, snap := range []orgPublicSnapshot{{}, {Generation: "1", Expires: time.Now().Add(time.Hour).Format(time.RFC3339Nano)}, {Complete: true, Generation: "1", Expires: time.Now().Add(-time.Second).Format(time.RFC3339Nano)}} {
		ctx := context.WithValue(context.Background(), orgActorFenceKey{}, &orgWatch{current: snap})
		// A nil client/store would panic if either were used before policy admission.
		if err := collectAnalyticsActors(ctx, nil, nil, []string{"N"}, true); err == nil {
			t.Fatal("missing grant was admitted")
		}
	}
}
