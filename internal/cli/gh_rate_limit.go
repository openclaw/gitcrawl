package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
)

const ghSharedRateLimitFilePrefix = "_rate_limit_"

type ghSharedRateLimitState struct {
	Host      string    `json:"host"`
	TokenHash string    `json:"token_hash"`
	Limit     int       `json:"limit,omitempty"`
	Remaining int       `json:"remaining"`
	ResetAt   time.Time `json:"reset_at,omitempty"`
	Resource  string    `json:"resource,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
	Source    string    `json:"source,omitempty"`
	Low       bool      `json:"low"`
	Threshold int       `json:"threshold"`
}

func (a *App) observeGitHubRateLimit(baseURL string) gh.RateLimitObserver {
	return func(token string, snapshot gh.RateLimitSnapshot) {
		a.githubTokenMu.Lock()
		a.observedGitHubToken = token
		a.githubTokenMu.Unlock()
		_ = a.writeSharedRateLimit(baseURL, token, snapshot, "syncer")
	}
}

func (a *App) writeSharedRateLimit(baseURL, token string, snapshot gh.RateLimitSnapshot, source string) error {
	if strings.TrimSpace(token) == "" || snapshot.Remaining < 0 {
		return nil
	}
	dir, err := a.ghCommandCacheDir()
	if err != nil {
		return err
	}
	state := ghSharedRateLimitState{
		Host:      ghRateLimitSnapshotHost(snapshot, baseURL),
		TokenHash: ghRateLimitTokenHash(token),
		Limit:     snapshot.Limit,
		Remaining: snapshot.Remaining,
		ResetAt:   snapshot.ResetAt,
		Resource:  snapshot.Resource,
		UpdatedAt: time.Now().UTC(),
		Source:    source,
		Threshold: ghRateLimitLowRemaining(),
	}
	state.Low = state.Remaining <= state.Threshold && (state.ResetAt.IsZero() || time.Now().Before(state.ResetAt))
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return writeAtomicFile(filepath.Join(dir, ghRateLimitFileName(baseURL, state.TokenHash)), data, 0o600)
}

func ghRateLimitFileName(baseURL, tokenHash string) string {
	base := strings.TrimRight(baseURL, "/")
	if base == "" || strings.EqualFold(base, "https://api.github.com") {
		base = "https://api.github.com"
	}
	sum := sha256.Sum256([]byte(base))
	return ghSharedRateLimitFilePrefix + "api_" + hex.EncodeToString(sum[:16]) + "_" + tokenHash + ".json"
}

func (a *App) sharedRateLimitState(ctx context.Context) (ghSharedRateLimitState, bool) {
	cfg, err := config.LoadRuntime(a.configPath)
	if err != nil {
		return ghSharedRateLimitState{}, false
	}
	token := a.resolveGitHubToken(ctx, cfg)
	if token.Value == "" {
		return ghSharedRateLimitState{}, false
	}
	return a.sharedRateLimitStateForToken(token.Value)
}

func (a *App) sharedRateLimitStateForToken(token string) (ghSharedRateLimitState, bool) {
	baseURL := githubBaseURL()
	host := "github.com"
	if baseURL != "" {
		host = ghRateLimitHostForAPIBaseURL(baseURL)
		if host == "" {
			return ghSharedRateLimitState{}, false
		}
	}
	dir, err := a.ghCommandCacheDir()
	if err != nil {
		return ghSharedRateLimitState{}, false
	}
	tokenHash := ghRateLimitTokenHash(token)
	path := filepath.Join(dir, ghRateLimitFileName(baseURL, tokenHash))
	data, err := os.ReadFile(path)
	if err != nil {
		return ghSharedRateLimitState{}, false
	}
	var state ghSharedRateLimitState
	if err := json.Unmarshal(data, &state); err != nil || state.Host != host || state.TokenHash != tokenHash {
		return ghSharedRateLimitState{}, false
	}
	state.Threshold = ghRateLimitLowRemaining()
	state.Low = state.Remaining <= state.Threshold && (state.ResetAt.IsZero() || time.Now().Before(state.ResetAt))
	return state, true
}

func ghRateLimitHost() string {
	if host := strings.TrimSpace(os.Getenv("GH_HOST")); host != "" {
		return safeFileToken(host)
	}
	return "github.com"
}

func ghRateLimitSnapshotHost(snapshot gh.RateLimitSnapshot, baseURL string) string {
	if host := strings.TrimSpace(snapshot.Host); host != "" {
		return safeFileToken(host)
	}
	if host := ghRateLimitHostForAPIBaseURL(baseURL); host != "" {
		return host
	}
	return ghRateLimitHost()
}

func ghRateLimitHostForAPIBaseURL(baseURL string) string {
	return safeFileToken(gh.RateLimitHostForBaseURL(baseURL))
}

func ghRateLimitTokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])[:16]
}

func ghRateLimitLowRemaining() int {
	if raw := strings.TrimSpace(os.Getenv("GITCRAWL_GH_RATE_LIMIT_LOW_REMAINING")); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil && value >= 0 {
			return value
		}
	}
	return 250
}

func ghRateLimitStateMaxAge() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("GITCRAWL_GH_RATE_LIMIT_MAX_AGE")); raw != "" {
		if duration, err := time.ParseDuration(raw); err == nil && duration > 0 {
			return duration
		}
	}
	return 30 * time.Minute
}

func safeFileToken(value string) string {
	replacer := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return strings.Trim(replacer.Replace(value), "._")
}
