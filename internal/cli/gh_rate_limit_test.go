package cli

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
)

func TestSharedRateLimitStateRoundTrip(t *testing.T) {
	t.Setenv("GH_HOST", "")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "")
	t.Setenv("GITHUB_BASE_URL", "")
	ctx := context.Background()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	t.Setenv("GITHUB_TOKEN", "")
	cfg := config.Default()
	cfg.CacheDir = filepath.Join(dir, "cache")
	cfg.Env = map[string]string{"GITHUB_TOKEN": "gh-token"}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}
	t.Setenv("GITCRAWL_GH_RATE_LIMIT_LOW_REMAINING", "10")
	t.Setenv("GITCRAWL_GH_RATE_LIMIT_MAX_AGE", "1h")

	app := New()
	app.configPath = cfgPath
	resetAt := time.Now().Add(time.Hour).UTC()
	writeFillPRDetailsRateLimitState(t, cfg.CacheDir, "gh-token", 40, resetAt, time.Now())
	if _, err := app.captureRateLimit(ctx); err == nil {
		t.Fatal("accepted legacy quota without endpoint identity")
	}
	if err := app.writeSharedRateLimit("", "gh-token", gh.RateLimitSnapshot{
		Host:      "github.com",
		Limit:     5000,
		Remaining: 5,
		ResetAt:   resetAt,
		Resource:  "core",
	}, "test"); err != nil {
		t.Fatalf("write rate limit: %v", err)
	}

	state, ok := app.sharedRateLimitStateForToken("gh-token")
	if !ok {
		t.Fatalf("missing shared rate limit state")
	}
	if !state.Low || state.Remaining != 5 || state.Threshold != 10 || state.Resource != "core" {
		t.Fatalf("state = %#v", state)
	}
	if state, ok := app.sharedRateLimitState(ctx); !ok || state.Remaining != 5 {
		t.Fatalf("shared state = %#v ok=%v", state, ok)
	}
	observer := app.observeGitHubRateLimit("")
	observer("gh-token", gh.RateLimitSnapshot{Host: "github.com", Limit: 5000, Remaining: 6, ResetAt: resetAt, Resource: "core"})
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://api.github.com/")
	if state, ok := app.sharedRateLimitStateForToken("gh-token"); !ok || state.Remaining != 6 {
		t.Fatalf("observed state = %#v ok=%v", state, ok)
	}
}

func TestCaptureRateLimitUsesSyncEndpoint(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	cfg := config.Default()
	cfg.CacheDir = filepath.Join(dir, "cache")
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GITHUB_TOKEN", "fixture")
	t.Setenv("GH_HOST", "github.com")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://ghe.example:8443/api/v3")
	app := New()
	app.configPath = cfgPath
	observe := app.observeGitHubRateLimit(githubBaseURL())
	app.observeGitHubRateLimit("")("fixture", gh.RateLimitSnapshot{Host: "github.com", Remaining: 500})
	if _, err := app.captureRateLimit(ctx); err == nil {
		t.Error("accepted quota from another API host")
	}
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://api.github.com:8443")
	if _, err := app.captureRateLimit(ctx); err == nil {
		t.Error("accepted quota from another port")
	}
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://ghe.example:8443/api/v3")
	observe("fixture", gh.RateLimitSnapshot{Host: "ghe.example:8443", Remaining: 23})
	if got, err := app.captureRateLimit(ctx); err != nil || got.Remaining != 23 {
		t.Fatalf("capture quota = %+v, err=%v", got, err)
	}
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://ghe.example:8443/staging/api/v3")
	if _, err := app.captureRateLimit(ctx); err == nil {
		t.Error("accepted quota from a different API path")
	}
	if _, ok := app.currentFillRateLimit(ctx, 10); ok {
		t.Error("accepted fill quota from a different API path")
	}
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://ghe.example:8443/api/v3/")
	if got, err := app.captureRateLimit(ctx); err != nil || got.Remaining != 23 {
		t.Fatalf("trailing slash changed quota lookup: %+v, err=%v", got, err)
	}
	host := strings.Repeat(strings.Repeat("a", 63)+".", 3) + "example"
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://"+host+"/api/v3")
	app.observeGitHubRateLimit(githubBaseURL())("fixture", gh.RateLimitSnapshot{Host: host, Remaining: 10})
	if got, err := app.captureRateLimit(ctx); err != nil || got.Remaining != 10 {
		t.Fatalf("long API host quota = %+v, err=%v", got, err)
	}
}

func TestGHRateLimitHostHelpers(t *testing.T) {
	t.Setenv("GH_HOST", "")
	t.Setenv("GITHUB_BASE_URL", "")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "")
	t.Setenv("GITCRAWL_GH_RATE_LIMIT_LOW_REMAINING", "50")

	if got := ghRateLimitHostForAPIBaseURL("https://api.github.com"); got != "github.com" {
		t.Fatalf("api host = %q", got)
	}
	if got := ghRateLimitHostForAPIBaseURL("https://api.github.com:8443"); got != "api.github.com_8443" {
		t.Fatalf("api host with custom port = %q", got)
	}
	if got := ghRateLimitHostForAPIBaseURL("https://ghe.example/api/v3"); got != "ghe.example" {
		t.Fatalf("ghe host = %q", got)
	}
	if got := ghRateLimitSnapshotHost(gh.RateLimitSnapshot{Host: "api.github.com"}, ""); got != "api.github.com" {
		t.Fatalf("snapshot host = %q", got)
	}
	t.Setenv("GH_HOST", "enterprise.example")
	if got := ghRateLimitSnapshotHost(gh.RateLimitSnapshot{}, ""); got != "enterprise.example" {
		t.Fatalf("env snapshot host = %q", got)
	}
	t.Setenv("GH_HOST", "")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "https://api.github.com")
	if got := ghRateLimitSnapshotHost(gh.RateLimitSnapshot{}, githubBaseURL()); got != "github.com" {
		t.Fatalf("base url snapshot host = %q", got)
	}
	if got := safeFileToken(" host/name:value "); got != "host_name_value" {
		t.Fatalf("safe token = %q", got)
	}
	if got := ghRateLimitLowRemaining(); got != 50 {
		t.Fatalf("low remaining = %d", got)
	}
	if hash := ghRateLimitTokenHash("gh-token"); len(hash) != 16 {
		t.Fatalf("hash = %q", hash)
	}
}
