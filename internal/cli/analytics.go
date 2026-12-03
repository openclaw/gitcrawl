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

func (a *App) analyticsClient(ctx context.Context, cfg config.Config) (*gh.Client, error) {
	token := a.resolveGitHubToken(ctx, cfg)
	var provider func(context.Context) (string, error)
	var e error
	if a.githubTokenCommand != nil {
		provider, e = githubTokenProvider(*a.githubTokenCommand)
		if e != nil {
			return nil, e
		}
	}
	if provider != nil {
		fetch := provider
		var mu sync.Mutex
		var cached string
		var expires time.Time
		provider = func(ctx context.Context) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if cached != "" && time.Now().Before(expires) {
				return cached, nil
			}
			value, e := fetch(ctx)
			if e != nil {
				return "", e
			}
			cached = value
			expires = time.Now().Add(45 * time.Minute)
			return value, nil
		}
		a.analyticsTokenProvider = provider
	}
	if provider == nil && token.Value == "" {
		return nil, fmt.Errorf("missing GitHub credential")
	}
	return gh.New(gh.Options{Token: token.Value, TokenProvider: provider, BaseURL: githubBaseURL(), RateLimit: a.observeGitHubRateLimit(ctx), RateLimitReserve: analyticsCoreReserve}), nil
}
func (a *App) runAnalytics(ctx context.Context, args []string) error {
	for _, arg := range args {
		if arg == "--help" || arg == "-h" {
			_, err := fmt.Fprintln(a.Stdout, "Usage: gitcrawl [--config SOURCE_CONFIG] [--github-token-command TOKEN_HELPER] analytics owner/repo [--status|--apply|--enrich] [--watch|--once] [--org-watch] [--json]\nWithout action flags: read-only publication audit. --status reads bounded failure/recovery status; --apply repairs retained timestamps; --enrich collects actor evidence; --watch maintains GraphQL updates.")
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
	var org *orgWatch
	if *orgMode || *orgCensus {
		if *orgCensus && (*watch || *once || *enrich || *orgMode) {
			return fmt.Errorf("--org-census cannot be combined with acquisition")
		}
		if a.githubTokenCommand == nil || *apply || *status || (!*orgCensus && *watch == *once) {
			return fmt.Errorf("--org-watch requires --github-token-command and exactly one of --watch/--once; --apply/--status are not allowed")
		}
		if *orgID == 0 && owner == "openclaw" {
			*orgID = 252820863
		}
		if *orgID <= 0 {
			return fmt.Errorf("--org-watch requires a positive --org-id")
		}
		org = &orgWatch{org: owner, orgID: *orgID, primary: owner + "/" + repo}
	}
	if !*orgMode && !*orgCensus && *orgID != 0 {
		return fmt.Errorf("--org-id requires --org-watch")
	}
	a.format = FormatJSON
	cfg, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return e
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
	if !*apply && !*enrich && !*watch && !*once {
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
	rt, e := a.openLocalRuntime(ctx)
	if e != nil {
		return e
	}
	defer rt.Store.Close()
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
	client, e := a.analyticsClient(ctx, cfg)
	if e != nil {
		return e
	}
	if *watch || *once {
		if e = rt.Store.SeedAnalyticsNodes(ctx, true); e != nil {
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
	for i := range actorClients {
		token := a.resolveGitHubToken(ctx, cfg)
		actorClients[i] = gh.New(gh.Options{Token: token.Value, TokenProvider: a.analyticsTokenProvider, BaseURL: githubBaseURL(), RateLimit: a.observeGitHubRateLimit(ctx), RateLimitReserve: analyticsCoreReserve})
	}
	poll := func(ctx context.Context) error {
		if org != nil {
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
				_ = poll(pollCtx)
				select {
				case <-pollCtx.Done():
					return
				case <-time.After(time.Until(nextPoll)):
				}
			}
		}()
	}
	if *enrich {
		for _, profiles := range []bool{true, false} {
			if e = rt.Store.SeedAnalyticsNodes(ctx, profiles); e != nil {
				return e
			}
		}
		actorCtx := ctx
		if org != nil {
			actorCtx = gh.WithOrgActors(context.WithValue(ctx, orgActorFenceKey{}, org), org.allowActor)
		}
		e = maintainAnalyticsEnrichment(ctx, parallelWatch, 2*time.Minute, func() error {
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
		e = poll(ctx)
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
	token := a.resolveGitHubToken(ctx, cfg)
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
	client := gh.New(gh.Options{Token: token.Value, TokenProvider: a.analyticsTokenProvider, BaseURL: githubBaseURL(), RateLimit: a.observeGitHubRateLimit(ctx), RateLimitReserve: reserve, GraphQLResponseLimit: responseLimit, GraphQLQuotaGuard: operation == "review_state"})
	// The watch owner has already validated and opened this store. Reopening it
	// for every two threads repeats full-archive migration audits and serializes
	// otherwise independent network work. Native transactions still own writes.
	stats, err := syncer.New(client, s).Sync(ctx, syncer.Options{Owner: owner, Repo: repo, GraphQLHistory: true, ReviewStateOnly: operation == "review_state", ReceiptOperation: operation, State: "all", Numbers: numbers, IncludeComments: true, IncludePRMetadata: true, Reporter: reporter})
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
	if org != nil {
		generation = org.actorGeneration()
	}
	nodes, err := client.AnalyticsNodes(ctx, ids, profiles)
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
