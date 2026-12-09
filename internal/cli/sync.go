package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/syncer"
)

func (a *App) runSync(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	since := fs.String("since", "", "GitHub since timestamp")
	state := fs.String("state", "", "GitHub issue state: open|closed|all; default open")
	numbersRaw := fs.String("numbers", "", "comma-separated issue or pull request numbers")
	limitRaw := fs.String("limit", "", "maximum issue/PR rows")
	jsonOut := fs.Bool("json", false, "write JSON output")
	octopool := fs.Bool("octopool", false, "acquire REST metadata and comments through Octopool without direct fallback")
	incremental := fs.Bool("incremental", false, "resume the qualified Octopool all-state comments checkpoint")
	graphqlHistory := fs.Bool("graphql-history", false, "batch exact conversation and PR metadata collection through GraphQL")
	includeComments := fs.Bool("include-comments", false, "hydrate issue comments, PR reviews, and PR review comments")
	force := fs.Bool("force", false, "download selected data even when issue comments are unchanged")
	includePRDetails := fs.Bool("include-pr-details", false, "hydrate PR files, commits, checks, and workflow runs")
	withRaw := fs.String("with", "", "extra hydration: pr-metadata, pr-details")
	progressFile := fs.String("progress-file", "", "write an atomic sanitized sync progress snapshot")
	appToken := fs.String("github-app-token-env", "", "environment variable with trusted mint-acquisition-token JSON")
	timeout := fs.Duration("timeout", 15*time.Minute, "bounded App seed lifetime (at most one hour)")
	if err := fs.Parse(normalizeCommandArgs(args, map[string]bool{"numbers": true, "since": true, "state": true, "limit": true, "with": true, "progress-file": true, "github-app-token-env": true, "timeout": true})); err != nil {
		return usageErr(err)
	}
	a.applyCommandJSON(*jsonOut)
	if fs.NArg() != 1 {
		return usageErr(fmt.Errorf("sync requires owner/repo"))
	}
	owner, repo, err := parseOwnerRepo(fs.Arg(0))
	if err != nil {
		return usageErr(err)
	}
	limit, err := parseOptionalPositiveInt(*limitRaw)
	if err != nil {
		return usageErr(err)
	}
	numbers, err := parseOptionalThreadNumberList(*numbersRaw, owner+"/"+repo)
	if err != nil {
		return usageErr(err)
	}
	if flagWasSet(fs, "numbers") && len(numbers) == 0 {
		return usageErr(fmt.Errorf("--numbers requires at least one thread reference"))
	}
	with, err := parseSyncWith(*withRaw)
	if err != nil {
		return usageErr(err)
	}
	appAuth := flagWasSet(fs, "github-app-token-env")
	if appAuth {
		if *appToken == "" || !validAccessEnvName(*appToken) || *timeout <= 0 || *timeout > time.Hour {
			return usageErr(errors.New("App seed requires an explicit token environment name and timeout in (0, 1h]"))
		}
		if *octopool || *incremental || a.githubTokenCommand != nil || os.Getenv("OCTOPOOL_TOKEN") != "" || os.Getenv("OCTOPOOL_URL") != "" || os.Getenv("OCTOPOOL_POOL") != "" {
			return usageErr(errors.New("App seed cannot be combined with Octopool or a GitHub token command"))
		}
		if origin := githubBaseURL(); origin != "" && origin != "https://api.github.com" {
			return usageErr(errors.New("App seed requires the fixed GitHub HTTPS origin"))
		}
		if *graphqlHistory || *includePRDetails || with["pr-details"] {
			return usageErr(errors.New("App seed supports REST parents, comments and PR metadata; GraphQL history and full PR details are unsupported"))
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	} else if flagWasSet(fs, "timeout") {
		return usageErr(errors.New("sync --timeout requires --github-app-token-env"))
	}
	if *octopool && (*graphqlHistory || *includePRDetails || len(with) != 0 || a.githubTokenCommand != nil) {
		return usageErr(fmt.Errorf("--octopool does not support GraphQL history, PR enrichment or --github-token-command"))
	}
	if *incremental && (!*octopool || strings.TrimSpace(*state) != "all" || !*includeComments || flagWasSet(fs, "since") || flagWasSet(fs, "numbers") || flagWasSet(fs, "limit") || *graphqlHistory || *includePRDetails || len(with) != 0) {
		return usageErr(fmt.Errorf("--incremental requires --octopool --state all --include-comments without --since, --numbers, --limit or enrichment"))
	}
	progress, err := newSyncProgressWriter(
		*progressFile,
		owner+"/"+repo,
	)
	if err != nil {
		return usageErr(err)
	}
	if err := progress.report(syncer.SyncProgress{
		Stage: syncer.SyncProgressConnecting,
	}); err != nil {
		return err
	}

	stats, target, err := a.syncRepository(ctx, owner, repo, syncOptions{
		AppTokenEnv:       *appToken,
		Octopool:          *octopool,
		Incremental:       *incremental,
		GraphQLHistory:    *graphqlHistory,
		Since:             strings.TrimSpace(*since),
		State:             strings.TrimSpace(*state),
		Limit:             limit,
		Numbers:           numbers,
		IncludeComments:   *includeComments,
		Force:             *force,
		IncludePRMetadata: with["pr-metadata"],
		IncludePRDetails:  *includePRDetails || with["pr-details"],
		Progress:          progress.report,
	})
	terminalState := syncProgressSucceeded
	if err != nil {
		terminalState = syncProgressFailed
	}
	err = errors.Join(err, progress.finish(terminalState))
	if stats.Repository == "" {
		return err
	}
	result := struct {
		syncer.Stats
		dbTargetInfo
	}{Stats: stats, dbTargetInfo: target}
	return errors.Join(err, a.writeOutput("sync", result, true))
}

type syncOptions struct {
	AppTokenEnv       string
	Octopool          bool
	Incremental       bool
	GraphQLHistory    bool
	Since             string
	State             string
	Limit             int
	Numbers           []int
	IncludeComments   bool
	Force             bool
	IncludePRMetadata bool
	IncludePRDetails  bool
	Quiet             bool
	RateLimitReserve  int
	Progress          syncer.SyncProgressReporter
}

type fillPRDetailsResult struct {
	Repository       string               `json:"repository"`
	Selected         int                  `json:"selected"`
	Filled           int                  `json:"filled"`
	Remaining        int                  `json:"remaining"`
	Numbers          []int                `json:"numbers,omitempty"`
	Order            string               `json:"order"`
	Limit            int                  `json:"limit,omitempty"`
	BatchSize        int                  `json:"batch_size"`
	StoppedReason    string               `json:"stopped_reason,omitempty"`
	RateLimit        *fillRateLimitResult `json:"rate_limit,omitempty"`
	StartedAt        string               `json:"started_at"`
	FinishedAt       string               `json:"finished_at"`
	Batches          []fillPRDetailsBatch `json:"batches,omitempty"`
	IncludeComments  bool                 `json:"include_comments,omitempty"`
	JSONProgress     bool                 `json:"json_progress,omitempty"`
	ReserveRateLimit int                  `json:"reserve_rate_limit,omitempty"`
	dbTargetInfo
}

type fillPRDetailsBatch struct {
	Index              int                  `json:"index"`
	Numbers            []int                `json:"numbers"`
	PullRequestsSynced int                  `json:"pull_requests_synced"`
	PRDetailsSynced    int                  `json:"pr_details_synced"`
	RateLimit          *fillRateLimitResult `json:"rate_limit,omitempty"`
}

type fillRateLimitResult struct {
	Host      string `json:"host,omitempty"`
	Resource  string `json:"resource,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	Remaining int    `json:"remaining"`
	ResetAt   string `json:"reset_at,omitempty"`
	Low       bool   `json:"low,omitempty"`
}

func (a *App) runFillPRDetails(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("fill-pr-details", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	limitRaw := fs.String("limit", "", "maximum missing PR details to hydrate")
	order := fs.String("order", "newest-first", "missing PR order: newest-first|oldest-first|open-first")
	batchSizeRaw := fs.String("batch-size", "50", "PRs to hydrate per sync batch")
	reserveRaw := fs.String("reserve-rate-limit", "1500", "keep this best-effort observed floor for shared-token GitHub quota")
	jsonProgress := fs.Bool("json-progress", false, "write newline JSON progress events to stderr")
	includeComments := fs.Bool("include-comments", false, "also hydrate issue comments and PR reviews while filling details")
	jsonOut := fs.Bool("json", false, "write JSON output")
	if err := fs.Parse(normalizeCommandArgs(args, map[string]bool{"limit": true, "order": true, "batch-size": true, "reserve-rate-limit": true})); err != nil {
		return usageErr(err)
	}
	a.applyCommandJSON(*jsonOut)
	if fs.NArg() != 1 {
		return usageErr(fmt.Errorf("fill-pr-details requires owner/repo"))
	}
	owner, repoName, err := parseOwnerRepo(fs.Arg(0))
	if err != nil {
		return usageErr(err)
	}
	limit, err := parseOptionalPositiveInt(*limitRaw)
	if err != nil {
		return usageErr(err)
	}
	batchSize, err := parseOptionalPositiveInt(*batchSizeRaw)
	if err != nil {
		return usageErr(err)
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	reserve, err := parseOptionalPositiveInt(*reserveRaw)
	if err != nil {
		return usageErr(err)
	}
	startedAt := time.Now().UTC().Format(time.RFC3339Nano)
	rt, err := a.openLocalRuntime(ctx)
	if err != nil {
		return err
	}
	repo, err := rt.repository(ctx, owner, repoName)
	if err != nil {
		_ = rt.Store.Close()
		if errors.Is(err, sql.ErrNoRows) {
			return err // already names the repository and the sync command
		}
		return fmt.Errorf("repository %s/%s is not in the local archive; run gitcrawl sync first: %w", owner, repoName, err)
	}
	numbers, err := rt.Store.MissingPullRequestDetailNumbers(ctx, repo.ID, store.MissingPullRequestDetailOptions{Limit: limit, Order: *order})
	if closeErr := rt.Store.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	result := fillPRDetailsResult{
		Repository:       repo.FullName,
		Selected:         len(numbers),
		Numbers:          numbers,
		Order:            strings.TrimSpace(*order),
		Limit:            limit,
		BatchSize:        batchSize,
		StartedAt:        startedAt,
		IncludeComments:  *includeComments,
		JSONProgress:     *jsonProgress,
		ReserveRateLimit: reserve,
		dbTargetInfo:     rt.dbTarget(),
	}
	var syncErr error
	for i := 0; i < len(numbers); i += batchSize {
		end := i + batchSize
		if end > len(numbers) {
			end = len(numbers)
		}
		batchNumbers := append([]int(nil), numbers[i:end]...)
		if *jsonProgress {
			a.writeFillPRDetailsProgress(fillPRDetailsProgressEvent{
				Event:      "batch_start",
				Repository: repo.FullName,
				Batch:      len(result.Batches) + 1,
				Numbers:    batchNumbers,
			})
		}
		stats, _, err := a.syncRepository(ctx, owner, repoName, syncOptions{
			Numbers:          batchNumbers,
			IncludeComments:  *includeComments,
			IncludePRDetails: true,
			Quiet:            *jsonProgress,
			RateLimitReserve: reserve,
		})
		var reserveErr *gh.RateLimitReserveError
		var rate fillRateLimitResult
		var hasRate bool
		if errors.As(err, &reserveErr) {
			// The stopping request owns this snapshot; do not resolve credentials
			// or inspect a different resource after the quota guard has fired.
			rate, hasRate = fillRateLimitResultFromSnapshot(reserveErr.RateLimit, reserve), true
		} else if err == nil {
			rate, hasRate = a.currentFillRateLimit(ctx, reserve)
		}
		batch := fillPRDetailsBatch{
			Index:              len(result.Batches) + 1,
			Numbers:            batchNumbers,
			PullRequestsSynced: stats.PullRequestsSynced,
			PRDetailsSynced:    stats.PRDetailsSynced,
		}
		if hasRate {
			batch.RateLimit = &rate
			result.RateLimit = &rate
		}
		if err == nil || stats.PRDetailsSynced > 0 {
			result.Batches = append(result.Batches, batch)
		}
		result.Filled += stats.PRDetailsSynced
		if err != nil {
			syncErr = err
			result.StoppedReason = "sync-failed"
			if reserveErr != nil {
				result.StoppedReason = "rate-limit-reserve"
			}
			break
		}
		if *jsonProgress {
			a.writeFillPRDetailsProgress(fillPRDetailsProgressEvent{
				Event:      "batch_done",
				Repository: repo.FullName,
				Batch:      batch.Index,
				Numbers:    batchNumbers,
				Filled:     result.Filled,
				RateLimit:  batch.RateLimit,
			})
		}
	}
	result.Remaining = result.Selected - result.Filled
	if result.Remaining < 0 {
		result.Remaining = 0
	}
	result.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	return errors.Join(syncErr, a.writeOutput("fill-pr-details", result, true))
}

type fillPRDetailsProgressEvent struct {
	Event      string               `json:"event"`
	Repository string               `json:"repository"`
	Batch      int                  `json:"batch"`
	Numbers    []int                `json:"numbers"`
	Filled     int                  `json:"filled,omitempty"`
	RateLimit  *fillRateLimitResult `json:"rate_limit,omitempty"`
}

func (a *App) writeFillPRDetailsProgress(event fillPRDetailsProgressEvent) {
	data, err := json.Marshal(event)
	if err != nil {
		return
	}
	fmt.Fprintln(a.Stderr, string(data))
}

func (a *App) currentFillRateLimit(ctx context.Context, reserve int) (fillRateLimitResult, bool) {
	cfg, err := config.LoadRuntime(a.configPath)
	if err != nil {
		return fillRateLimitResult{}, false
	}
	token := a.resolveGitHubToken(ctx, cfg)
	if token.Value == "" {
		return fillRateLimitResult{}, false
	}
	host := ghRateLimitHostForAPIBaseURL(githubBaseURL())
	if host == "" {
		host = "github.com"
	}
	state, ok := a.sharedRateLimitStateForTokenHost(token.Value, host)
	if !ok {
		return fillRateLimitResult{}, false
	}
	if !fillRateLimitStateFresh(state, time.Now().UTC()) {
		return fillRateLimitResult{}, false
	}
	result := fillRateLimitResult{
		Host:      state.Host,
		Resource:  state.Resource,
		Limit:     state.Limit,
		Remaining: state.Remaining,
		Low:       state.Remaining <= reserve,
	}
	if !state.ResetAt.IsZero() {
		result.ResetAt = state.ResetAt.Format(time.RFC3339)
	}
	return result, true
}

func fillRateLimitResultFromSnapshot(snapshot gh.RateLimitSnapshot, reserve int) fillRateLimitResult {
	result := fillRateLimitResult{
		Host:      snapshot.Host,
		Resource:  snapshot.Resource,
		Limit:     snapshot.Limit,
		Remaining: snapshot.Remaining,
		Low:       snapshot.Remaining <= reserve,
	}
	if !snapshot.ResetAt.IsZero() {
		result.ResetAt = snapshot.ResetAt.Format(time.RFC3339)
	}
	return result
}

func fillRateLimitStateFresh(state ghSharedRateLimitState, now time.Time) bool {
	if !state.ResetAt.IsZero() && !now.Before(state.ResetAt) {
		return false
	}
	if !state.UpdatedAt.IsZero() && now.Sub(state.UpdatedAt) > ghRateLimitStateMaxAge() {
		return false
	}
	return true
}

func parseSyncWith(value string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, part := range strings.Split(value, ",") {
		name := strings.TrimSpace(part)
		if name == "" {
			continue
		}
		switch name {
		case "pr-metadata", "pr-details":
			out[name] = true
		default:
			return nil, fmt.Errorf("unsupported --with value %q", name)
		}
	}
	return out, nil
}

func (a *App) syncRepository(ctx context.Context, owner, repo string, options syncOptions) (syncer.Stats, dbTargetInfo, error) {
	cfg, err := config.LoadRuntime(a.configPath)
	if err != nil {
		return syncer.Stats{}, dbTargetInfo{}, err
	}
	client, err := a.syncGitHubClient(ctx, cfg, owner+"/"+repo, options)
	if err != nil {
		return syncer.Stats{}, dbTargetInfo{}, err
	}
	if err := config.EnsureRuntimeDirs(cfg); err != nil {
		return syncer.Stats{}, dbTargetInfo{}, err
	}
	rt, err := a.openLocalRuntime(ctx)
	if err != nil {
		return syncer.Stats{}, dbTargetInfo{}, err
	}
	defer rt.Store.Close()
	target := rt.dbTarget()

	var reporter gh.Reporter
	var logger *slog.Logger
	if !options.Quiet {
		reporter = func(message string) {
			fmt.Fprintln(a.Stderr, message)
		}
		logger = progressLogger(a.Stderr)
	}
	service := syncer.New(client, rt.Store)
	stats, err := service.Sync(ctx, syncer.Options{
		Octopool:          options.Octopool,
		Incremental:       options.Incremental,
		GraphQLHistory:    options.GraphQLHistory,
		Owner:             owner,
		Repo:              repo,
		State:             strings.TrimSpace(options.State),
		Since:             strings.TrimSpace(options.Since),
		Limit:             options.Limit,
		Numbers:           options.Numbers,
		IncludeComments:   options.IncludeComments,
		Force:             options.Force,
		IncludePRMetadata: options.IncludePRMetadata,
		IncludePRDetails:  options.IncludePRDetails,
		Reporter:          reporter,
		Logger:            logger,
		Progress:          options.Progress,
	})
	return stats, target, err
}

func (a *App) syncGitHubClient(ctx context.Context, cfg config.Config, repository string, options syncOptions) (*gh.Client, error) {
	if options.AppTokenEnv != "" {
		deadline, _ := ctx.Deadline()
		raw := []byte(os.Getenv(options.AppTokenEnv))
		token, err := gh.DecodeAcquisitionToken(raw, repository, deadline)
		clear(raw)
		if err != nil {
			return nil, err
		}
		client, _, err := gh.NewAppAcquisition(ctx, token)
		return client, err
	}
	if options.Octopool {
		return gh.NewOctopool(strings.TrimSpace(os.Getenv("OCTOPOOL_URL")), strings.TrimSpace(os.Getenv("OCTOPOOL_POOL")), strings.TrimSpace(os.Getenv("OCTOPOOL_TOKEN")), repository)
	}
	token := a.resolveGitHubToken(ctx, cfg)
	var provider func(context.Context) (string, error)
	if a.githubTokenCommand != nil {
		command, err := githubTokenProvider(*a.githubTokenCommand)
		if err != nil {
			return nil, err
		}
		provider = func(ctx context.Context) (string, error) {
			a.githubTokenMu.Lock()
			a.observedGitHubToken = ""
			a.githubTokenMu.Unlock()
			return command(ctx)
		}
	}
	if a.analyticsTokenProvider != nil {
		provider = a.analyticsTokenProvider
	}
	if provider == nil && token.Value == "" {
		return nil, fmt.Errorf("missing GitHub token: set %s or authenticate gh", cfg.GitHub.TokenEnv)
	}
	baseURL := githubBaseURL()
	return gh.New(gh.Options{
		PageCacheDir:     filepath.Join(cfg.CacheDir, "http-pages"),
		ForceRefresh:     options.Force,
		Token:            token.Value,
		TokenProvider:    provider,
		BaseURL:          baseURL,
		RateLimit:        a.observeGitHubRateLimit(ctx),
		RateLimitReserve: options.RateLimitReserve,
	}), nil
}
