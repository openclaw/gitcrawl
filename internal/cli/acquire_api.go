package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/acquireapi"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/github"
)

func (a *App) runAcquireAPI(ctx context.Context, args []string) (commandErr error) {
	fs := flag.NewFlagSet("acquire-api", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	endpoint := fs.String("endpoint", "", "PostgreSQL archive API origin")
	lifecycleReader := fs.String("lifecycle-reader-endpoint", "", "optional read origin for the scheduled lifecycle candidate query")
	lifecycleTokenEnv := fs.String("lifecycle-reader-token-env", "", "optional reader credential environment name for the separate lifecycle reader")
	source := fs.String("source", "", "canonical registered archive ID")
	repo := fs.String("repo", "", "owner/repository")
	publisher := fs.String("publisher-token-env", "", "environment variable with acquisition publisher credential")
	reader := fs.String("reader-token-env", "", "environment variable with archive reader credential")
	appToken := fs.String("github-app-token-env", "", "environment variable with trusted mint-acquisition-token JSON")
	appTokenStdin := fs.Bool("github-app-token-stdin", false, "read one trusted mint-acquisition-token JSON envelope from stdin")
	appQuotaDir := fs.String("github-app-quota-dir", "", "private directory shared by workers on the same GitHub App installation")
	includeSharedGraphQLQuota := fs.Bool("include-shared-graphql-quota", false, "report shared GitHub App GraphQL quota counts in multi-turn JSON")
	numbers := fs.String("numbers-file", "", "fixed historical number selection (no SQLite)")
	parents := fs.String("parent-selection-file", "", "audited parent-only identity selection (no child fetches)")
	commits := fs.Bool("commits", false, "pinned default-branch commit and attribution scan")
	cycle := fs.Bool("cycle", false, "one resumable reporting turn: incremental, commits, lifecycle, historical")
	cycleTurns := fs.Int("cycle-turns", 1, "maximum sequential turns in one cycle invocation (requires --cycle)")
	cycleOneWindow := fs.Bool("cycle-one-window", false, "yield before the next incremental turn in a multi-turn cycle")
	cycleResumePartial := fs.Bool("cycle-resume-partial", false, "resume checkpointed work within a guarded Octopool cycle window using per-turn limits")
	commitPages := fs.Int("commit-max-pages", 100, "maximum atomic commit pages per invocation")
	commitUntil := fs.String("commits-until", "", "exclusive end of an explicit historical commit scan, RFC3339 (requires --commits)")
	lifecycle := fs.String("lifecycle-numbers-file", "", "fixed lifecycle parent numbers (1..500, no SQLite)")
	lifecycleLookback := fs.Duration("lifecycle-lookback", 0, "overlap before a new lifecycle window (0..30m, requires a window-based cycle)")
	maxPages := fs.Int("lifecycle-max-pages", 100, "maximum lifecycle provider pages per invocation")
	pullDetails := fs.String("pull-detail-numbers-file", "", "retained public PR numbers for supplemental file and commit collection (1..500)")
	pullPages := fs.Int("pull-detail-max-pages", 100, "maximum PR detail page and seal writes per invocation")
	since := fs.String("since", "", "initial incremental lower bound, RFC3339")
	timeout := fs.Duration("timeout", 10*time.Minute, "bounded invocation lifetime")
	commitTimeout := fs.Duration("commit-timeout", acquireapi.DefaultCommitTimeout, "per-request bound for run and page commits")
	limit := fs.Int("max-threads", 100, "maximum complete threads per invocation")
	parentPage := fs.Int("parent-page-size", 100, "repository page size (1..100)")
	childPage := fs.Int("child-page-size", 20, "child page size (1..100)")
	jsonOut := fs.Bool("json", false, "write JSON output")
	if err := fs.Parse(args); err != nil {
		return usageErr(err)
	}
	if (*jsonOut || a.format == FormatJSON) && a.Stderr != nil {
		defer func() {
			if commandErr == nil {
				return
			}
			cause := github.RequestFailureEvidence(commandErr)
			if cause["code"] != nil {
				// Keep stdout and the original command failure intact.
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"kind": "github_acquisition_failure", "cause": cause})
			}
		}()
	}
	var appTokenEnvSet, appQuotaDirSet, lifecycleAuth, lifecycleLookbackSet, cycleTurnsSet, pullPagesSet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "github-app-token-env":
			appTokenEnvSet = true
		case "github-app-quota-dir":
			appQuotaDirSet = true
		case "lifecycle-reader-token-env":
			lifecycleAuth = true
		case "lifecycle-lookback":
			lifecycleLookbackSet = true
		case "cycle-turns":
			cycleTurnsSet = true
		case "pull-detail-max-pages":
			pullPagesSet = true
		}
	})
	if fs.NArg() != 0 || *endpoint == "" || *source == "" || *repo == "" || *timeout <= 0 || *timeout > 12*time.Hour || *publisher == "" || *reader == "" || !validAccessEnvName(*publisher) || !validAccessEnvName(*reader) {
		return usageErr(errors.New("acquire-api requires endpoint, source, repo and explicit publisher/reader token environment names"))
	}
	if appTokenEnvSet && (*appTokenStdin || !validAccessEnvName(*appToken) || *appToken == *publisher || *appToken == *reader) {
		return usageErr(errors.New("github-app-token-env requires a distinct environment name and cannot be combined with github-app-token-stdin"))
	}
	appAuth := appTokenEnvSet || *appTokenStdin
	if appQuotaDirSet && (!appAuth || *appQuotaDir == "") {
		return usageErr(errors.New("github-app-quota-dir requires GitHub App authentication and a nonempty path"))
	}
	octopoolToken := os.Getenv("OCTOPOOL_TOKEN")
	reserveMode := os.Getenv("OCTOPOOL_ACQUISITION_RESERVE")
	if reserveMode != "" && reserveMode != "1" {
		return usageErr(errors.New("OCTOPOOL_ACQUISITION_RESERVE must be unset or 1"))
	}
	if appAuth && (reserveMode != "" || octopoolToken != "" || os.Getenv("OCTOPOOL_URL") != "" || os.Getenv("OCTOPOOL_POOL") != "") {
		return usageErr(errors.New("GitHub App acquisition cannot be combined with Octopool configuration"))
	}
	if reserveMode != "" && *parents != "" {
		return usageErr(errors.New("guarded Octopool acquisition does not support bulk parent selection"))
	}
	if pullPagesSet && *pullDetails == "" {
		return usageErr(errors.New("pull-detail-max-pages requires pull-detail-numbers-file"))
	}
	if *pullDetails != "" {
		if *cycle || *commits || *parents != "" || *numbers != "" || *lifecycle != "" || *since != "" {
			return usageErr(errors.New("PR details require a standalone retained PR selection"))
		}
		if !appAuth && reserveMode == "" {
			return usageErr(errors.New("PR detail acquisition requires GitHub App authentication or the Octopool quota guard"))
		}
		if *limit < 1 || *limit > 500 || *childPage < 1 || *childPage > 100 || *pullPages < 1 || *pullPages > 10000 {
			return usageErr(errors.New("PR detail selection or page bounds are invalid"))
		}
	}
	if cycleTurnsSet && (!*cycle || *cycleTurns < 1 || *cycleTurns > acquireapi.MaxCycleTurns) {
		return usageErr(fmt.Errorf("cycle-turns requires --cycle and a value of 1..%d", acquireapi.MaxCycleTurns))
	}
	if *cycleOneWindow && (!*cycle || *cycleTurns < 2) {
		return usageErr(fmt.Errorf("cycle-one-window requires --cycle and --cycle-turns 2..%d", acquireapi.MaxCycleTurns))
	}
	if *cycleResumePartial && (!*cycleOneWindow || reserveMode != "1") {
		return usageErr(errors.New("cycle-resume-partial requires --cycle-one-window and guarded Octopool acquisition"))
	}
	if *includeSharedGraphQLQuota && (!appQuotaDirSet || !*cycle || *cycleTurns < 2 || !(*jsonOut || a.format == FormatJSON)) {
		return usageErr(errors.New("include-shared-graphql-quota requires --github-app-quota-dir and multi-turn cycle JSON"))
	}
	if *cycle && (*commits || *parents != "") {
		return usageErr(errors.New("cycle cannot be combined with commits or parent selection"))
	}
	if *lifecycleReader != "" && (!*cycle || *lifecycle != "") {
		return usageErr(errors.New("lifecycle-reader-endpoint requires a window-based cycle"))
	}
	if lifecycleLookbackSet && (!*cycle || *lifecycle != "") {
		return usageErr(errors.New("lifecycle-lookback requires a window-based cycle"))
	}
	if *lifecycleLookback < 0 || *lifecycleLookback > 30*time.Minute || *lifecycleLookback%time.Microsecond != 0 {
		return usageErr(errors.New("lifecycle-lookback must be between 0 and 30m with microsecond precision"))
	}
	var lifecycleToken string
	if lifecycleAuth {
		if *lifecycleReader == "" || !validAccessEnvName(*lifecycleTokenEnv) || *lifecycleTokenEnv == *publisher || *lifecycleTokenEnv == *appToken {
			return usageErr(errors.New("lifecycle-reader-token-env requires a separate lifecycle endpoint and a reader credential environment name"))
		}
		lifecycleToken = os.Getenv(*lifecycleTokenEnv)
		if lifecycleToken == "" || (appTokenEnvSet && lifecycleToken == os.Getenv(*appToken)) || lifecycleToken == octopoolToken {
			return usageErr(errors.New("lifecycle reader credential is missing or uses provider authentication"))
		}
	}
	if *commits && (*lifecycle != "" || *parents != "" || *numbers != "") {
		return usageErr(errors.New("commits cannot be combined with thread selections"))
	}
	var commitUpper time.Time
	if *commitUntil != "" {
		if !*commits {
			return usageErr(errors.New("commits-until requires --commits"))
		}
		value, err := time.Parse(time.RFC3339Nano, *commitUntil)
		if err != nil || value.IsZero() || value.Nanosecond()%1000 != 0 {
			return usageErr(errors.New("commits-until requires an RFC3339 timestamp with microsecond precision"))
		}
		commitUpper = value.UTC()
	}
	if !*cycle && *lifecycle != "" && (*parents != "" || *numbers != "") {
		return usageErr(errors.New("lifecycle selection cannot be combined with parent-selection-file or numbers-file"))
	}
	if !*commits && !*cycle {
		var set bool
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "commit-max-pages" {
				set = true
			}
		})
		if set {
			return usageErr(errors.New("commit-max-pages requires commits"))
		}
	}
	if *lifecycle == "" && !*cycle {
		var lifecycleFlag bool
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "lifecycle-max-pages" {
				lifecycleFlag = true
			}
		})
		if lifecycleFlag {
			return usageErr(errors.New("lifecycle-max-pages requires cycle or lifecycle-numbers-file"))
		}
	}
	options := acquireapi.Options{Repository: *repo, MaxThreads: *limit, ParentPageSize: *parentPage, ChildPageSize: *childPage}
	var parentSelection acquireapi.ParentSelection
	if *parents != "" {
		if *numbers != "" || *since != "" || *parentPage < 1 || *parentPage > 100 {
			return usageErr(errors.New("parent selection cannot be combined with numbers-file or since; page size must be 1..100"))
		}
		f, err := os.Open(*parents)
		if err != nil {
			return err
		}
		raw, err := io.ReadAll(io.LimitReader(f, (16<<20)+1))
		f.Close()
		if err != nil {
			return err
		}
		parentSelection, err = acquireapi.DecodeParentSelection(raw, *repo)
		if err != nil {
			return usageErr(err)
		}
	}
	if *since != "" {
		t, err := time.Parse(time.RFC3339Nano, *since)
		if err != nil {
			return usageErr(err)
		}
		options.Since = t
	}
	numberFile := *numbers
	if *pullDetails != "" {
		numberFile = *pullDetails
	} else if *lifecycle != "" && !*cycle {
		numberFile = *lifecycle
	}
	var lifecycleNumbers []int
	if numberFile != "" {
		var err error
		options.Numbers, err = readAcquisitionNumbers(numberFile)
		if err != nil {
			return err
		}
		if *pullDetails != "" && len(options.Numbers) > *limit {
			return usageErr(errors.New("PR detail selection exceeds max-threads"))
		}
	}
	if *cycle && *lifecycle != "" {
		var err error
		lifecycleNumbers, err = readAcquisitionNumbers(*lifecycle)
		if err != nil {
			return err
		}
	}
	// This path never loads archive config or asks gh for a provider credential.
	// An existing Access binding is used only when explicitly selected via config.
	cfg := config.Default()
	cfg.Remote.Endpoint = *endpoint
	if a.configPath != "" {
		loaded, err := config.Load(a.configPath)
		if err != nil {
			return err
		}
		cfg.CloudflareAccess = loaded.CloudflareAccess
	}
	h, err := remoteAccessHTTPClient(cfg)
	if err != nil {
		return err
	}
	readerToken := os.Getenv(*reader)
	publisherToken := os.Getenv(*publisher)
	invalidCallerToken := strings.IndexFunc(octopoolToken, func(c rune) bool { return c < '!' || c > '~' }) >= 0
	if invalidCallerToken || octopoolToken != "" && (octopoolToken == readerToken || octopoolToken == publisherToken) {
		return usageErr(errors.New("Octopool caller credential must differ from archive credentials and use printable ASCII without spaces"))
	}
	api, err := acquireapi.NewClient(*endpoint, *source, publisherToken, readerToken, h.Transport)
	if err != nil {
		return err
	}
	if *lifecycleReader != "" {
		if err = api.SetLifecycleReader(*lifecycleReader, lifecycleToken); err != nil {
			return usageErr(err)
		}
	}
	if err = api.SetCommitTimeout(*commitTimeout); err != nil {
		return usageErr(err)
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	var rest *github.Client
	var graph *github.OctopoolConversations
	if appAuth {
		deadline, _ := ctx.Deadline()
		var raw []byte
		if *appTokenStdin {
			raw, err = readAppCredential(ctx, a.Stdin)
			if err != nil {
				return err
			}
		} else {
			raw = []byte(os.Getenv(*appToken))
		}
		token, decodeErr := github.DecodeAcquisitionToken(raw, *repo, deadline)
		lifecycleUsesProvider := lifecycleToken != "" && (lifecycleToken == token.Token || lifecycleToken == string(raw))
		clear(raw)
		if decodeErr != nil {
			return decodeErr
		}
		if lifecycleUsesProvider {
			return usageErr(errors.New("lifecycle reader credential uses provider authentication"))
		}
		if appQuotaDirSet {
			rest, graph, err = github.NewAppAcquisitionWithQuotaDir(ctx, token, *appQuotaDir)
		} else {
			rest, graph, err = github.NewAppAcquisition(ctx, token)
		}
	} else if reserveMode != "" || *cycle || *parents != "" || *lifecycle != "" || *commits {
		newProvider := github.NewOctopoolConversations
		if reserveMode != "" {
			newProvider = github.NewOctopoolAcquisition
		}
		graph, err = newProvider(os.Getenv("OCTOPOOL_URL"), os.Getenv("OCTOPOOL_POOL"), octopoolToken, *repo)
		if err == nil {
			rest = graph.Client
		}
	} else {
		rest, err = github.NewOctopool(os.Getenv("OCTOPOOL_URL"), os.Getenv("OCTOPOOL_POOL"), octopoolToken, *repo)
	}
	if err != nil {
		return err
	}
	var result acquireapi.Result
	if *pullDetails != "" {
		payload, collectErr := acquireapi.RunPullDetails(ctx, api, rest, acquireapi.PullDetailOptions{Repository: *repo, Numbers: options.Numbers, PageSize: *childPage, Pages: *pullPages})
		a.applyCommandJSON(*jsonOut)
		if outputErr := a.writeOutput("acquire-api", payload, *jsonOut); outputErr != nil {
			return outputErr
		}
		if collectErr != nil {
			return fmt.Errorf("acquire-api PR details: %w", collectErr)
		}
		return nil
	} else if *cycle {
		cycleOptions := acquireapi.CycleOptions{
			Conversations: options, LifecycleNumbers: lifecycleNumbers,
			CommitMaxPages: *commitPages, LifecycleMaxPages: *maxPages,
			LifecycleLookback: *lifecycleLookback,
			OneWindow:         *cycleOneWindow, ContinuePartial: *cycleResumePartial,
		}
		var payload any
		var cycleErr error
		if *cycleTurns == 1 {
			payload, cycleErr = acquireapi.RunCycle(ctx, api, rest, graph, cycleOptions)
		} else {
			turns, err := acquireapi.RunCycleTurns(ctx, api, rest, graph, cycleOptions, *cycleTurns)
			var quotaAccounting github.AppQuotaGraphQLAccounting
			if *includeSharedGraphQLQuota {
				quotaAccounting = rest.SharedGraphQLQuotaAccounting()
			}
			payload, cycleErr = struct {
				Turns []acquireapi.CycleResult `json:"turns"`
				github.AppQuotaGraphQLAccounting
			}{Turns: turns, AppQuotaGraphQLAccounting: quotaAccounting}, err
		}
		a.applyCommandJSON(*jsonOut)
		if outputErr := a.writeOutput("acquire-api", payload, *jsonOut); outputErr != nil {
			return outputErr
		}
		if cycleErr != nil {
			return fmt.Errorf("acquire-api cycle: %w", cycleErr)
		}
		return nil
	} else if *parents != "" || *lifecycle != "" || *commits {
		if *commits {
			result, err = acquireapi.RunCommits(ctx, api, graph, acquireapi.CommitOptions{Repository: *repo, Since: options.Since, Until: commitUpper, MaxPages: *commitPages})
		} else if *lifecycle != "" {
			if len(options.Numbers) > *limit || *limit < 1 || *limit > 500 {
				return usageErr(errors.New("lifecycle selection exceeds max-threads (1..500)"))
			}
			result, err = acquireapi.RunLifecycle(ctx, api, graph, acquireapi.LifecycleOptions{Repository: *repo, Numbers: options.Numbers, Since: options.Since, MaxPages: *maxPages})
		} else {
			result, err = acquireapi.RunParents(ctx, api, graph, acquireapi.ParentOptions{Selection: parentSelection, MaxParents: *limit, BatchSize: min(*parentPage, 50)})
		}
	} else {
		result, err = acquireapi.Run(ctx, api, rest, options)
	}
	a.applyCommandJSON(*jsonOut)
	if outputErr := a.writeOutput("acquire-api", result, *jsonOut); outputErr != nil {
		return outputErr
	}
	if err != nil {
		return fmt.Errorf("acquire-api: %w", err)
	}
	return nil
}

func readAppCredential(ctx context.Context, input io.Reader) ([]byte, error) {
	type readResult struct {
		raw []byte
		err error
	}
	result := make(chan readResult)
	go func() {
		raw, err := io.ReadAll(io.LimitReader(portableContextReader{ctx: ctx, reader: input}, github.MaxAcquisitionTokenBytes+1))
		select {
		case result <- readResult{raw: raw, err: err}:
		case <-ctx.Done():
			clear(raw)
		}
	}()
	select {
	case read := <-result:
		if read.err != nil {
			clear(read.raw)
			if ctx.Err() != nil {
				return nil, fmt.Errorf("reading installation credential from stdin: %w", ctx.Err())
			}
			return nil, errors.New("could not read installation credential from stdin")
		}
		return read.raw, nil
	case <-ctx.Done():
		// A supervisor pipe belongs to this invocation. Close it on cancellation
		// without waiting on a blocking descriptor to release its pending read.
		if closer, ok := input.(io.Closer); ok {
			go func() { _ = closer.Close() }()
		}
		return nil, fmt.Errorf("reading installation credential from stdin: %w", ctx.Err())
	}
}

func readAcquisitionNumbers(path string) ([]int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, 16<<20+1))
	f.Close()
	if err != nil {
		return nil, err
	}
	if len(raw) > 16<<20 {
		return nil, usageErr(errors.New("historical selection exceeds 16 MiB"))
	}
	var numbers []int
	for _, word := range strings.FieldsFunc(string(raw), func(r rune) bool { return r == ',' || r == ' ' || r == '\n' || r == '\r' || r == '\t' }) {
		n, err := strconv.Atoi(word)
		if err != nil {
			return nil, usageErr(errors.New("invalid historical number"))
		}
		numbers = append(numbers, n)
	}
	if len(numbers) == 0 {
		return nil, usageErr(errors.New("empty historical selection"))
	}
	return numbers, nil
}
