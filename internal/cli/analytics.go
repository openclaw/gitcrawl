package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/syncer"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type orgCredentialKey struct{}
type analyticsProvider func(context.Context) (string, error)

// Validate a fresh helper result before it enters the shared cache. A failed
// refresh never falls back to either the old token or an ambient credential.
func cachedAnalyticsProvider(fetch analyticsProvider, installationOnly bool, now func() time.Time) analyticsProvider {
	var mu sync.Mutex
	var cached string
	var expires time.Time
	return func(ctx context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if cached != "" && now().Before(expires) {
			return cached, nil
		}
		value, err := fetch(ctx)
		if err != nil {
			return "", err
		}
		if installationOnly && (!strings.HasPrefix(value, "ghs_") || len(value) <= 4) {
			return "", errors.New("organization watch requires a GitHub App installation token")
		}
		cached, expires = value, now().Add(45*time.Minute)
		return value, nil
	}
}

func (a *App) orgCredentialContext(ctx context.Context) (context.Context, error) {
	if raw := githubBaseURL(); raw != "" && strings.TrimSuffix(raw, "/") != "https://api.github.com" {
		return nil, errors.New("organization watch requires https://api.github.com")
	}
	if a.githubTokenCommand == nil {
		return nil, errors.New("organization watch requires a managed installation credential")
	}
	fetch, err := githubTokenProvider(*a.githubTokenCommand)
	if err != nil {
		return nil, err
	}
	provider := cachedAnalyticsProvider(fetch, true, time.Now)
	if _, err = provider(ctx); err != nil {
		return nil, err
	}
	return context.WithValue(ctx, orgCredentialKey{}, provider), nil
}

// All primary, parallel actor and history clients inherit one immutable origin
// and validated rotating helper in org mode, without a static fallback token.
func (a *App) analyticsOptions(ctx context.Context, cfg config.Config) gh.Options {
	opts := gh.Options{RateLimit: a.observeGitHubRateLimit(ctx), RateLimitReserve: analyticsCoreReserve}
	if provider, ok := ctx.Value(orgCredentialKey{}).(analyticsProvider); ok {
		opts.BaseURL, opts.TokenProvider = "https://api.github.com", provider
	} else {
		opts.BaseURL, opts.Token, opts.TokenProvider = githubBaseURL(), a.resolveGitHubToken(ctx, cfg).Value, a.analyticsTokenProvider
	}
	return opts
}

func (a *App) analyticsClient(ctx context.Context, cfg config.Config) (*gh.Client, error) {
	if _, scoped := ctx.Value(orgCredentialKey{}).(analyticsProvider); !scoped {
		a.analyticsTokenProvider = nil
		if a.githubTokenCommand != nil {
			fetch, err := githubTokenProvider(*a.githubTokenCommand)
			if err != nil {
				return nil, err
			}
			a.analyticsTokenProvider = cachedAnalyticsProvider(fetch, false, time.Now)
		}
	}
	opts := a.analyticsOptions(ctx, cfg)
	if opts.TokenProvider == nil && opts.Token == "" {
		return nil, fmt.Errorf("missing GitHub credential")
	}
	return gh.New(opts), nil
}
func (a *App) runAnalytics(ctx context.Context, args []string) error {
	for _, arg := range args {
		if arg == "--help" || arg == "-h" {
			_, err := fmt.Fprintln(a.Stdout, "Usage: gitcrawl [--config SOURCE_CONFIG] [--github-token-command TOKEN_HELPER] analytics owner/repo [--status|--apply|--enrich] [--watch|--once] [--org-watch [--org-code] | --org-census | --org-grants-only | --org-code-status] [--json]\nWithout action flags: read-only publication audit. --status reads bounded failure/recovery status; --apply repairs retained timestamps; --enrich collects actor evidence; --watch maintains GraphQL updates. --org-grants-only publishes public inventory once without acquiring history or actors.")
			return err
		}
	}

	fs := flag.NewFlagSet("analytics", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	apply := fs.Bool("apply", false, "apply source publication corrections")
	enrich := fs.Bool("enrich", false, "collect missing provider identities and actor profiles")
	watch := fs.Bool("watch", false, "maintain GraphQL updates every two minutes")
	once := fs.Bool("once", false, "run one GraphQL update cycle")
	status := fs.Bool("status", false, "read bounded collection, failure and recovery status")
	orgID := fs.Int64("org-id", 0, "pinned GitHub organization ID for org-watch")
	orgCensus := fs.Bool("org-census", false, "read-only public organization and installation census; does not open the archive")
	grantsOnly := fs.Bool("org-grants-only", false, "publish current public grants once without acquisition")
	codeStatus := fs.Bool("org-code-status", false, "read retained code coverage under the current public grant without acquisition")
	orgCode := fs.Bool("org-code", false, "use bounded idle time for authorized default-branch code manifests; requires --org-watch --watch")
	orgMode := fs.Bool("org-watch", false, "also schedule confirmed public installation repositories in this owner")
	fs.Bool("json", false, "JSON output")
	if e := fs.Parse(normalizeCommandArgs(args, map[string]bool{"org-id": true})); e != nil {
		return e
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("analytics requires owner/repo")
	}
	owner, repo, e := parseOwnerRepo(fs.Arg(0))
	if e != nil {
		return e
	}
	if *codeStatus {
		if *orgCode || *watch || *once || *apply || *status || *orgCensus || *grantsOnly || *orgMode || *enrich {
			return errors.New("--org-code-status is a read-only standalone action")
		}
		if *orgID == 0 && owner == "openclaw" {
			*orgID = 252820863
		}
		if *orgID <= 0 {
			return errors.New("--org-code-status requires a pinned organization ID")
		}
		cfg, err := config.LoadRuntime(a.configPath)
		if err != nil {
			return err
		}
		a.format = FormatJSON
		return a.orgCodeCoverage(ctx, cfg, owner, *orgID)
	}
	if *orgCode && (!*orgMode || !*watch || *once || *orgCensus || *grantsOnly || *status || *apply) {
		return errors.New("--org-code requires --org-watch --watch and cannot run as another action")
	}
	var org *orgWatch
	if *orgMode || *orgCensus || *grantsOnly {
		if *grantsOnly && (*watch || *once || *apply || *enrich || *status || *orgMode || *orgCensus) {
			return errors.New("--org-grants-only cannot be combined with another analytics action")
		}
		if *grantsOnly && a.githubTokenCommand == nil {
			return errors.New("--org-grants-only requires --github-token-command")
		}
		if *orgCensus && (*watch || *once || *enrich || *orgMode) {
			return fmt.Errorf("--org-census cannot be combined with acquisition")
		}
		if a.githubTokenCommand == nil || *apply || *status || (*orgMode && *watch == *once) {
			return fmt.Errorf("--org-watch requires --github-token-command and exactly one of --watch/--once; --apply/--status are not allowed")
		}
		if *once && *enrich {
			return fmt.Errorf("--org-watch --once cannot be combined with --enrich")
		}
		if *orgID == 0 && owner == "openclaw" {
			*orgID = 252820863
		}
		if *orgID <= 0 {
			return fmt.Errorf("--org-watch requires a positive --org-id")
		}
		if !*grantsOnly {
			ctx, e = a.orgCredentialContext(ctx)
			if e != nil {
				return e
			}
		}
		org = &orgWatch{org: owner, orgID: *orgID, primary: owner + "/" + repo, eventOutput: a.Stderr}
	}
	if !*orgMode && !*orgCensus && !*grantsOnly && *orgID != 0 {
		return fmt.Errorf("--org-id requires --org-watch")
	}
	a.format = FormatJSON
	cfg, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return e
	}
	if *orgCode {
		org.codeRoot = filepath.Join(cfg.CacheDir, "org-code-v1")
	}
	if *orgCensus {
		c, err := a.analyticsClient(ctx, cfg)
		if err != nil {
			return err
		}
		return a.orgCensusReport(ctx, c, org)
	}
	if *status {
		if *apply || *enrich || *watch || *once {
			return fmt.Errorf("--status cannot be combined with collection actions")
		}
		rt, err := a.openLocalRuntimeReadOnly(ctx)
		if err != nil {
			return err
		}
		defer rt.Store.Close()
		result, err := rt.Store.AnalyticsIntegrityStatus(ctx, owner+"/"+repo)
		if err != nil {
			return err
		}
		return a.writeOutput("analytics_status", result, false)
	}
	if !*apply && !*enrich && !*watch && !*once && !*grantsOnly {
		rt, e := a.openLocalRuntimeReadOnly(ctx)
		if e != nil {
			return e
		}
		defer rt.Store.Close()
		r, e := rt.Store.RepairPublication(ctx, false)
		if e != nil {
			return e
		}
		return a.writeOutput("analytics_repair_dry_run", r, false)
	}
	lock, e := os.OpenFile(filepath.Join(filepath.Dir(cfg.DBPath), "runner.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	if e = lockPortableFile(lock); e != nil {
		return fmt.Errorf("collector ownership lock busy: %w", e)
	}
	ctx = context.WithValue(ctx, nativeOrgRunnerKey{}, nativeOrgRunnerLease{file: lock, archive: cfg.DBPath, modelConfigured: cfg.OpenAI.NativeInboxManifest != ""})
	if *grantsOnly {
		return a.runOrgGrantsOnly(ctx, cfg, org, a.discoverOrgGrants)
	}
	rt, e := a.openLocalRuntime(ctx)
	if e != nil {
		return e
	}
	defer rt.Store.Close()
	lease := ctx.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease)
	lease.store = rt.Store
	ctx = context.WithValue(ctx, nativeOrgRunnerKey{}, lease)
	if org != nil {
		if e = org.prepareReleaseFence(ctx, rt.Store); e != nil {
			return e
		}
		defer org.fence.Close()
	}
	if *apply {
		r, e := rt.Store.RepairPublication(ctx, true)
		if e != nil {
			return e
		}
		if e = a.writeOutput("analytics_repair", r, false); e != nil {
			return e
		}
	}
	if !*enrich && !*watch && !*once {
		return nil
	}
	if org != nil && *watch && cfg.OpenAI.NativeInboxManifest != "" && rt.Store.DB().Stats().MaxOpenConnections == 1 {
		finite, err := readFiniteHistory(ctx, rt.Store, org)
		if err != nil {
			fmt.Fprintln(a.Stderr, `{"event":"native_finite_history_manifest_refused"}`)
		}
		if finite != nil && err == nil {
			org.finite = finite
			ctx, finite.provider = gh.WithOrgFiniteProvider(ctx, org.noteExpansionDeadline)
		}
	}
	client, e := a.analyticsClient(ctx, cfg)
	if e != nil {
		return e
	}
	if org != nil && *watch {
		if _, _, fatal := a.orgCoverageMembership(ctx, rt.Store, client, org); fatal != nil {
			return fatal
		}
	}
	seedOrgActors := *watch && org != nil && cfg.OpenAI.NativeInboxManifest != ""
	if seedOrgActors && org.org == "openclaw" {
		authorCtx, stopAuthors := context.WithCancel(ctx)
		authorsDone := make(chan struct{})
		go func() {
			defer close(authorsDone)
			a.publishPRAuthorWitnesses(authorCtx, rt.Store, org.org, org.orgID)
		}()
		defer func() { stopAuthors(); <-authorsDone }()
	}
	if *watch || *once {
		if seedOrgActors {
			began := time.Now()
			result, err := rt.Store.SeedOrgWatchActors(ctx, *enrich)
			if err != nil {
				return err
			}
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_org_actor_seed", "identity_parents": *enrich, "at": time.Now().UTC(), "mode": result, "elapsed_ms": time.Since(began).Milliseconds()})
		} else if e = rt.Store.SeedAnalyticsNodes(ctx, true); e != nil {
			return e
		}
		var existing int
		if e = rt.Store.DB().QueryRowContext(ctx, "SELECT count(*) FROM analytics_coverage WHERE repository=?", owner+"/"+repo).Scan(&existing); e != nil {
			return e
		}
		if existing == 0 {
			b, err := os.ReadFile(filepath.Join(filepath.Dir(config.ResolvePath(a.configPath)), "status.json"))
			if err == nil {
				var status struct {
					Repository string `json:"repository"`
					Phase      string `json:"phase"`
					Discovery  []struct {
						Kind    string `json:"kind"`
						Done    int    `json:"done"`
						Total   *int   `json:"total"`
						Updated string `json:"updated_at"`
					} `json:"discovery"`
				}
				if json.Unmarshal(b, &status) == nil && strings.EqualFold(status.Repository, owner+"/"+repo) && status.Phase == "complete" && len(status.Discovery) == 2 {
					var through time.Time
					issues, prs := -1, -1
					valid := true
					for _, d := range status.Discovery {
						at, timeErr := time.Parse(time.RFC3339Nano, d.Updated)
						if d.Done != 1 || d.Total == nil || *d.Total < 0 || timeErr != nil {
							valid = false
							continue
						}
						if through.IsZero() || at.Before(through) {
							through = at
						}

						if d.Kind == "issues" {
							issues = *d.Total
						} else if d.Kind == "pullRequests" {
							prs = *d.Total
						} else {
							valid = false
						}
					}
					if valid && issues >= 0 && prs >= 0 {
						if e = rt.Store.SaveAnalyticsCoverage(ctx, owner+"/"+repo, through.UTC().Format(time.RFC3339Nano), issues, prs); e != nil {
							return e
						}
					}
				}
			}
		}
	}
	// Independent guarded clients permit disjoint evidence batches to overlap;
	// each preserves the normal quota reservation and uses the same cached token.
	actorClients := make([]*gh.Client, 8)
	if org != nil {
		org.expansion = client.OrgExpansionClient()
	}
	for i := range actorClients {
		if org != nil {
			actorClients[i] = org.expansion
		} else {
			actorClients[i] = gh.New(a.analyticsOptions(ctx, cfg))
		}
	}
	if org != nil && *watch && rt.Store.DB().Stats().MaxOpenConnections == 1 && (cfg.OpenAI.NativeInboxManifest != "" || (org.codeRoot != "" && nativeFilePageWrites)) {
		// Network waits use the existing source owner's lifetime and its one physical
		// writable connection. Provider calls hold no SQLite transaction.
		org.sharedModelWorkers = cfg.OpenAI.NativeInboxManifest != ""
		org.sharedFileWorker = org.codeRoot != "" && nativeFilePageWrites
		workerCtx, stop := context.WithCancel(ctx)
		var owners sync.WaitGroup
		org.historyActivity = gh.NewOrgHistoryActivity()
		owners.Add(1)
		go func() { defer owners.Done(); a.sampleNativeHistoryReadiness(workerCtx, rt.Store, org) }()
		if org.finite != nil {
			owners.Add(1)
			go func() { defer owners.Done(); a.runFiniteHistory(workerCtx, rt.Store, org, client) }()
		}
		if org.sharedModelWorkers {
			for _, summary := range []bool{false, true} {
				owners.Add(1)
				go func() { defer owners.Done(); a.nativeModelWorker(workerCtx, rt.Store, org, summary) }()
			}
		}
		if org.sharedFileWorker {
			owners.Add(1)
			go func() { defer owners.Done(); a.nativeLocalFileWorker(workerCtx, rt.Store, org) }()
			owners.Add(1)
			go func() { defer owners.Done(); a.nativeFileUpdateWorker(workerCtx, rt.Store, org) }()
		}
		defer func() {
			stop()
			owners.Wait()
			if a.Stderr != nil {
				summary := org.historyActivity.Report()
				summary["partial"] = true
				_ = json.NewEncoder(a.Stderr).Encode(summary)
			}
		}()
	}
	poll := func(ctx context.Context, nextPoll time.Time) error {
		if org != nil {
			if *watch {
				return a.orgPollBefore(ctx, rt.Store, client, org, owner, repo, nextPoll)
			}
			return a.orgPoll(ctx, rt.Store, client, org, owner, repo)
		}
		err := a.analyticsCycle(ctx, rt.Store, client, owner, repo)
		a.analyticsUpdateLog(err)
		return err
	}
	parallelWatch := *watch && *enrich
	if parallelWatch {
		pollCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		defer func() { cancel(); <-done }()
		go func() {
			defer close(done)
			for {
				nextPoll := time.Now().Add(analyticsPollInterval)
				_ = poll(pollCtx, nextPoll)
				select {
				case <-pollCtx.Done():
					return
				case <-time.After(time.Until(nextPoll)):
				}
			}
		}()
	}
	if *enrich {
		if !seedOrgActors {
			for _, profiles := range []bool{true, false} {
				if e = rt.Store.SeedAnalyticsNodes(ctx, profiles); e != nil {
					return e
				}
			}
		}
		actorCtx := ctx
		if org != nil {
			actorCtx = gh.WithOrgActors(context.WithValue(ctx, orgActorFenceKey{}, org), org.allowActor)
		}
		e = maintainAnalyticsEnrichment(ctx, parallelWatch, 2*time.Minute, func() error {
			// Do not dispatch actor workers before a current census is published.
			if org != nil {
				if org.actorGeneration() == "" {
					return nil
				}
				if err := org.expansionReady(ctx, rt.Store); errors.Is(err, errOrgCooldown) {
					return nil
				} else if err != nil {
					return err
				}
			}
			failedBatches := 0
			for _, profiles := range []bool{true, false, true} {
				cursor := ""
				for {
					var ids []string
					if profiles {
						ids, e = rt.Store.AnalyticsProfileNodes(ctx, 800, cursor)
					} else {
						ids, e = rt.Store.AnalyticsIdentityNodes(ctx, 800, cursor)
					}
					if e != nil {
						return e
					}
					if len(ids) == 0 {
						break
					}
					// Advance past failures for this pass; watch retries on its next poll.
					cursor = ids[len(ids)-1]
					var group sync.WaitGroup
					var failures []error
					var failureMu sync.Mutex
					for offset := 0; offset < len(ids); offset += 100 {
						part := append([]string(nil), ids[offset:min(offset+100, len(ids))]...)
						worker := actorClients[offset/100]
						group.Add(1)
						go func() {
							defer group.Done()
							err := collectAnalyticsActors(actorCtx, rt.Store, worker, part, profiles)
							if err != nil {
								failureMu.Lock()
								failures = append(failures, err)
								failureMu.Unlock()
							}
						}()
						if org != nil {
							group.Wait()
							batchErr := errors.Join(failures...)
							if errors.Is(batchErr, errOrgCooldownStorage) {
								return batchErr
							}
							if errors.Is(batchErr, errOrgCooldown) {
								return nil
							}
						}
					}
					group.Wait()
					if len(failures) > 0 {
						fmt.Fprintf(a.Stderr, "{\"event\":\"actor_enrichment_retry\",\"failed_batches\":%d}\n", len(failures))
						failedBatches += len(failures)
					}

					fmt.Fprintf(a.Stderr, "{\"event\":\"actor_enrichment\",\"profiles\":%t,\"nodes\":%d}\n", profiles, len(ids))

				}
			}
			if failedBatches > 0 && !parallelWatch {
				return fmt.Errorf("actor enrichment incomplete: %d failed batches", failedBatches)
			}
			return nil
		})
		if e != nil {
			return e
		}
	}

	if parallelWatch {
		<-ctx.Done()
		return ctx.Err()
	}
	for *watch || *once {
		nextPoll := time.Now().Add(analyticsPollInterval)
		e = poll(ctx, nextPoll)
		if e != nil {
			if !*watch {
				return &analyticsCommandError{cause: e}
			}
		}
		if !*watch {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(nextPoll)):
		}
	}
	return nil
}

type updateCheckpoint struct {
	Started string `json:"started"`
	Since   string `json:"since"`
	Kind    int    `json:"kind"`
	Cursor  string `json:"cursor"`
	Issues  int    `json:"issues"`
	PRs     int    `json:"prs"`
}

// Smaller requests prevent high-fanout conversation queries exhausting GitHub's
// execution deadline. Split a persistently failing transient batch without
// accepting partial conversation evidence or changing transports.
func (a *App) syncAnalyticsBatch(ctx context.Context, s *store.Store, owner, repo string, numbers []int, operation string) error {
	cfg, err := config.LoadRuntime(a.configPath)
	if err != nil {
		return err
	}
	opts := a.analyticsOptions(ctx, cfg)
	reserve := analyticsCoreReserve
	var responseLimit int64
	var responseBytes, points, providerMillis int64
	var reporter gh.Reporter
	if operation == "review_state" {
		reserve = analyticsReviewReserve
		responseLimit = 32 << 20
		// This call owns its client, history session and reporter. Synchronous
		// callbacks are never shared with the other analyticsNumbers workers.
		var effectiveRemaining, effectiveReset int
		reporter = func(message string) {
			var bytes, callNumber, millis int64
			if _, err := fmt.Sscanf(message, "[github] graphql bytes %d", &bytes); err == nil {
				responseBytes += bytes
				return
			}
			if _, err := fmt.Sscanf(message, "[github] graphql timing %d %d", &callNumber, &millis); err == nil {
				providerMillis += millis
				return
			}
			var providerRemaining, providerReset int
			if _, err := fmt.Sscanf(message, "[github] graphql quota provider_remaining %d provider_reset %d effective_remaining %d effective_reset %d", &providerRemaining, &providerReset, &effectiveRemaining, &effectiveReset); err == nil {
				return
			}
			var call, cost, remaining, reset int
			if _, err := fmt.Sscanf(message, "[github] graphql cost %d %d remaining %d reset %d", &call, &cost, &remaining, &reset); err == nil {
				points += int64(cost)
				fmt.Fprintf(a.Stderr, "{\"event\":\"review_state_cost\",\"at\":%q,\"points\":%d,\"remaining\":%d,\"reset_unix\":%d,\"provider_remaining\":%d,\"provider_reset_unix\":%d}\n", time.Now().UTC().Format(time.RFC3339Nano), cost, effectiveRemaining, effectiveReset, remaining, reset)
			}
		}
	}
	opts.RateLimitReserve, opts.GraphQLResponseLimit, opts.GraphQLQuotaGuard = reserve, responseLimit, operation == "review_state"
	client := gh.New(opts)
	// The watch owner has already validated and opened this store. Reopening it
	// for every two threads repeats full-archive migration audits and serializes
	// otherwise independent network work. Native transactions still own writes.
	var source syncer.GitHubClient = client
	if _, orgMode := ctx.Value(orgCredentialKey{}).(analyticsProvider); orgMode && operation != "review_state" {
		source = &orgPrimaryHistory{Client: client}
	}
	stats, err := syncer.New(source, s).Sync(ctx, syncer.Options{Owner: owner, Repo: repo, GraphQLHistory: true, ReviewStateOnly: operation == "review_state", ReceiptOperation: operation, State: "all", Numbers: numbers, IncludeComments: true, IncludePRMetadata: true, Reporter: reporter})
	if metrics, ok := ctx.Value(analyticsMetricsKey{}).(*analyticsWorkMetrics); ok {
		metrics.bytes.Add(responseBytes)
		metrics.points.Add(points)
		metrics.providerMillis.Add(providerMillis)
		metrics.dbMillis.Add(stats.PersistMillis)
		metrics.attempted.Add(int64(len(numbers)))
		if err == nil {
			metrics.recovered.Add(int64(stats.ThreadsSynced))
		}
	}
	return err
}

// A drained queue is not the end of a watch: new actors and stale profiles
// become eligible later. Initial source scanning happens outside this loop.
func maintainAnalyticsEnrichment(ctx context.Context, watch bool, interval time.Duration, drain func() error) error {
	for {
		if err := drain(); err != nil {
			return err
		}
		if !watch {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

// Reject partial data, then refetch healthy peers without provider-rejected IDs.
func collectAnalyticsActors(ctx context.Context, s *store.Store, client *gh.Client, ids []string, profiles bool) error {
	org, _ := ctx.Value(orgActorFenceKey{}).(*orgWatch)
	generation := ""
	var nodes []map[string]any
	var err error
	if org != nil {
		generation = org.actorGeneration()
		if generation == "" {
			return errors.New("organization actor grant unavailable")
		}
		err = org.dispatchExpansion(context.WithValue(ctx, orgExpansionKindKey{}, orgOwnerActors), s, func() error {
			if org.actorGeneration() != generation {
				return errors.New("organization actor grant changed")
			}
			var failure error
			nodes, failure = client.AnalyticsNodes(ctx, ids, profiles)
			return failure
		})
	} else {
		nodes, err = client.AnalyticsNodes(ctx, ids, profiles)
	}
	if err != nil {
		var rejected *gh.AnalyticsNodesError
		if errors.As(err, &rejected) {
			blocked := make(map[string]bool, len(rejected.IDs))
			for _, id := range rejected.IDs {
				blocked[id] = true
			}
			healthy := make([]string, 0, len(ids))
			for _, id := range ids {
				if !blocked[id] {
					healthy = append(healthy, id)
				}
			}
			if len(healthy) > 0 && len(healthy) < len(ids) {
				return errors.Join(err, collectAnalyticsActors(ctx, s, client, healthy, profiles))
			}
		}
		return err
	}
	at := time.Now().UTC().Format(time.RFC3339Nano)
	save := func(ctx context.Context) error {
		if profiles {
			return s.SaveActorProfiles(ctx, nodes, at)
		}
		return s.SaveActorEvidence(ctx, nodes, at)
	}
	if org != nil {
		return org.actorCommit(ctx, generation, save)
	}
	return save(ctx)
}
