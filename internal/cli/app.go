package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

const (
	defaultTUIMinSize          = 5
	defaultTUIWorkingSetLimit  = 500
	defaultClusterMaxSize      = 40
	defaultClusterFanout       = 16
	defaultClusterThreshold    = 0.80
	defaultCrossKindMinScore   = 0.93
	highConfidenceEdgeScore    = 0.90
	weakEdgeMinTitleOverlap    = 0.18
	deterministicRefScore      = 0.94
	bodyRefEvidencePrefixChars = 240
)

type App struct {
	analyticsTokenProvider func(context.Context) (string, error)
	githubTokenCommand     *string
	githubTokenMu          sync.Mutex
	observedGitHubToken    string
	Stdout                 io.Writer
	Stderr                 io.Writer
	Stdin                  io.Reader

	configPath            string
	format                OutputFormat
	noColor               bool
	getWorkingDirectory   func() (string, error)
	githubAuthTokenLookup func(context.Context) (string, error)
	dbTargetNoticeOnce    sync.Once
}

type OutputFormat string

const (
	FormatText OutputFormat = "text"
	FormatJSON OutputFormat = "json"
	FormatLog  OutputFormat = "log"
)

var version = "dev"

func New() *App {
	return &App{
		Stdout:              os.Stdout,
		Stderr:              os.Stderr,
		Stdin:               os.Stdin,
		format:              FormatText,
		getWorkingDirectory: os.Getwd,
	}
}

func (a *App) Run(ctx context.Context, args []string) error {
	var global gitcrawlRootArgs
	if err := global.parse(args); err != nil {
		return err
	}
	rest := global.Args
	if global.Help {
		return a.printHelp(ctx, rest)
	}

	resolvedFormat, err := resolveOutputFormat(global.Format, global.JSON)
	if err != nil {
		return usageErr(err)
	}
	a.configPath = strings.TrimSpace(global.Config)
	a.format = resolvedFormat
	a.noColor = global.NoColor
	a.githubTokenCommand = global.GitHubTokenCommand
	a.observedGitHubToken = ""

	if global.Version {
		return a.writeOutput("version", map[string]string{"version": version}, false)
	}
	if len(rest) == 0 {
		a.printUsage()
		return nil
	}
	run, args := a.lookupCommand(rest)
	if run == nil {
		if rest[0] == "serve" {
			return usageErr(fmt.Errorf("serve is not supported in gitcrawl"))
		}
		if !knownHelpTopic(rest[0]) {
			return usageErr(fmt.Errorf("unknown command %q", rest[0]))
		}
		if len(rest) == 2 && rest[1] == "help" {
			return a.printCommandUsage(rest[0])
		}
		if len(rest) > 1 {
			if rest[0] == "delivery" {
				return usageErr(fmt.Errorf("unknown delivery command. See gitcrawl help delivery"))
			}
			return usageErr(fmt.Errorf("unknown %s subcommand %q", rest[0], rest[1]))
		}
		switch rest[0] {
		case "metrics", "delivery":
			return a.printCommandUsage(rest[0])
		case "change-contract":
			return usageErr(fmt.Errorf("change-contract requires status, enable, bump or disable"))
		default:
			return usageErr(fmt.Errorf("%s requires a subcommand", rest[0]))
		}
	}
	if a.githubTokenCommand != nil && rest[0] == "capture" {
		return usageErr(fmt.Errorf("capture does not support --github-token-command: offline quota provenance for managed credentials is unavailable"))
	}
	if a.githubTokenCommand != nil && rest[0] == "delivery" {
		return usageErr(fmt.Errorf("delivery does not support --github-token-command; use explicit --token-env for the service"))
	}
	if a.githubTokenCommand != nil && (rest[0] == "acquire-api" || rest[0] == "discover-parents" || rest[0] == "mint-acquisition-token") {
		return usageErr(fmt.Errorf("%s does not support --github-token-command; use explicit service credentials", rest[0]))
	}
	if err := run.withSession(ctx, args); err != nil {
		return err
	}
	if releaseNotificationAllowed(rest) {
		a.maybeNotifyRelease(ctx, rest)
	}
	return nil
}

func (a *App) runVersion(_ context.Context, args []string) error {
	if len(args) != 0 {
		return usageErr(fmt.Errorf("version takes no arguments"))
	}
	return a.writeOutput("version", map[string]string{"version": version}, false)
}

type commandHandler func(context.Context, []string) error

func (run commandHandler) withSession(ctx context.Context, args []string) error {
	session := &portableCommandSession{}
	defer session.close()
	return run(context.WithValue(ctx, portableCommandKey{}, session), args)
}

func (a *App) commands() map[string]commandHandler {
	commands := map[string]commandHandler{
		"version":                            a.runVersion,
		"check-update":                       a.runCheckUpdate,
		"metadata":                           a.runMetadata,
		"whoami":                             a.runRemoteWhoami,
		"remote login":                       a.runRemoteLogin,
		"remote status":                      a.runRemoteStatus,
		"remote archives":                    a.runRemoteArchives,
		"remote whoami":                      a.runRemoteWhoami,
		"cloud publish":                      a.runCloudPublish,
		"init":                               a.runInit,
		"doctor":                             a.runDoctor,
		"status":                             a.runStatus,
		"analytics":                          a.runAnalytics,
		"sync":                               a.runSync,
		"acquire-api":                        a.runAcquireAPI,
		"mint-acquisition-token":             a.runMintAcquisitionToken,
		"discover-parents":                   a.runDiscoverParents,
		"fill-pr-details":                    a.runFillPRDetails,
		"threads":                            a.runThreads,
		"capture":                            a.runCapture,
		"delivery measure-seed":              a.runMeasureSeed,
		"delivery deliver-clusters":          a.runClusterDeliver,
		"delivery deliver-cluster-bootstrap": a.runClusterBootstrapDelivery,
		"delivery export-clusters":           a.runClusterExport,
		"purge-threads":                      a.runPurgeThreads,
		"close-thread":                       a.runCloseThread,
		"reopen-thread":                      a.runReopenThread,
		"close-cluster":                      a.runCloseCluster,
		"reopen-cluster":                     a.runReopenCluster,
		"exclude-cluster-member":             a.runExcludeClusterMember,
		"include-cluster-member":             a.runIncludeClusterMember,
		"set-cluster-canonical":              a.runSetClusterCanonical,
		"runs":                               a.runRuns,
		"sync-failures":                      a.runSyncFailures,
		"coverage":                           a.runCoverage,
		"search":                             a.runSearch,
		"code index":                         a.runCodeIndex,
		"gh":                                 a.runGHShim,
		"configure":                          a.runConfigure,
		"refresh":                            a.runRefresh,
		"summarize":                          a.runSummarize,
		"embed":                              a.runEmbed,
		"clusters":                           a.runClusters,
		"clusters-report":                    a.runClustersReport,
		"durable-clusters":                   a.runDurableClusters,
		"cluster-detail":                     a.runClusterDetail,
		"cluster-explain":                    a.runClusterDetail,
		"cluster-candidates":                 func(ctx context.Context, args []string) error { return a.runClusterCandidates(ctx, args, false) },
		"neighbors":                          a.runNeighbors,
		"cluster":                            a.runCluster,
		"portable prune":                     a.runPortablePrune,
		"portable export":                    a.runPortableExport,
		"portable refresh":                   a.runPortableRefresh,
		"tui":                                a.runTUI,
	}
	group := func(parent string, run func(context.Context, string, []string) error, names ...string) {
		for _, name := range names {
			commands[parent+" "+name] = func(ctx context.Context, args []string) error { return run(ctx, name, args) }
		}
	}
	group("search", a.runGHSearch, "issues", "issue", "prs", "pr", "pulls", "pull-requests")
	group("metrics", a.runMetrics, "collect", "import", "status")
	group("change-contract", a.runChangeContract, "status", "enable", "bump", "disable")
	group("delivery", a.runDelivery, "stage-seed", "status", "deliver")
	group("delivery", a.runRetainedSnapshot, "measure-snapshot", "export-snapshot")
	group("delivery", a.runClusterStage, "stage-clusters", "cluster-status")
	group("delivery", a.runClusterInputs, "measure-cluster-inputs", "build-cluster-candidate")
	group("delivery", a.runReconcileClusterDraft, "reconcile-cluster-draft", "prepare-cluster-bootstrap")
	group("delivery", a.runReportDelivery, "report-status", "verify-report", "upgrade", "stage-changes", "deliver-changes", "cycle")
	return commands
}

func (a *App) lookupCommand(args []string) (commandHandler, []string) {
	if strings.Contains(args[0], " ") {
		return nil, nil
	}
	commands := a.commands()
	if len(args) > 1 {
		if run := commands[args[0]+" "+args[1]]; run != nil {
			return run, args[2:]
		}
	}
	return commands[args[0]], args[1:]
}
