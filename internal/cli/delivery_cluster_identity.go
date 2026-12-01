package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/store"
)

func (a *App) runReconcileClusterDraft(ctx context.Context, command string, args []string) error {
	fs := flag.NewFlagSet("delivery "+command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	repo := fs.String("repo", "", "explicit owner/repo")
	generation := fs.String("generation", "", "SHA-256 of the saved candidate")
	endpoint := fs.String("candidate-endpoint", "", "dedicated candidate HTTP origin")
	source := fs.String("candidate-source", "", "admitted cluster source ID")
	tokenEnv := fs.String("candidate-token-env", "", "candidate reader credential environment variable")
	legacy := fs.String("identity-db", "", "absolute path to the retained identity archive")
	maxRows := fs.Int("max-rows", 0, "native and retained metadata row bound")
	maxRequests := fs.Int("max-requests", 0, "HTTP request bound")
	maxBytes := fs.Int64("max-bytes", 0, "HTTP response and retained metadata byte bound")
	timeout := fs.Duration("timeout", 0, "positive operation deadline")
	var bootstrap *clusterBootstrapOptions
	if command == "prepare-cluster-bootstrap" {
		bootstrap = clusterBootstrapFlags(fs)
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printCommandUsage("delivery")
		}
		return usageErr(errors.New("invalid cluster draft flags"))
	}
	_, _, repoErr := parseOwnerRepo(*repo)
	base, endpointErr := remoteAccessEndpoint(*endpoint)
	digest, digestErr := hex.DecodeString(*generation)
	if fs.NArg() != 0 || repoErr != nil || endpointErr != nil || digestErr != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != *generation ||
		!clusterCacheSourceID.MatchString(*source) || !validAccessEnvName(*tokenEnv) || !filepath.IsAbs(*legacy) || filepath.Clean(*legacy) != *legacy ||
		*maxRows <= 0 || *maxRequests <= 0 || *maxBytes <= 0 || *timeout <= 0 {
		return usageErr(errors.New("reconcile-cluster-draft requires repository, candidate endpoint/source/generation and reader credential name, absolute identity archive and positive bounds"))
	}
	if bootstrap != nil {
		if err := bootstrap.validate(); err != nil {
			return usageErr(err)
		}
	}
	token := os.Getenv(*tokenEnv)
	if !validClusterCacheToken(token) {
		return errors.New("candidate reader credential is invalid or missing")
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	left := *maxBytes
	draft, err := readClusterDraft(ctx, base.JoinPath("v1", "apps", "gitcrawl", "archives", *source, "cluster-candidates", *generation).String(), token, digest, &left)
	if err != nil {
		return err
	}
	if !strings.EqualFold(draft.Repository, *repo) || draft.Candidate.CacheSource != *source {
		return errors.New("cluster draft does not match the requested archive and repository")
	}
	cfg, _, err := a.loadConfigOrDefault()
	if err != nil {
		return err
	}
	cfg.Remote.Normalize()
	if draft.InputArchive != cfg.Remote.Archive {
		return errors.New("cluster draft does not match the configured primary archive")
	}
	primary, err := a.remoteClientWithResponseBudget(cfg, &left)
	if err != nil {
		return err
	}
	r := &clusterInputReader{client: primary, archive: cfg.Remote.Archive, pin: draft.SnapshotID, rowsLeft: *maxRows, requestsLeft: *maxRequests - 1}
	repoID, name, githubID, err := r.repository(ctx, *repo)
	if err != nil {
		return err
	}
	if githubID != draft.GitHubRepositoryID {
		return errors.New("cluster draft does not match the pinned GitHub repository identity")
	}
	var projection map[int64]store.NativeClusterContextThread
	if bootstrap != nil {
		projection = make(map[int64]store.NativeClusterContextThread)
	}
	threads, err := selectedDraftThreads(ctx, r, repoID, draft.Candidate, projection)
	if err != nil {
		return err
	}
	retained, err := store.ReadRetainedClusterIdentities(ctx, *legacy, name, githubID, store.NativeReportLimits{MaxRows: int64(r.rowsLeft), MaxBytes: left})
	if errors.Is(err, store.ErrNativeReportLimit) {
		return errClusterInputBound
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("could not verify retained identities for the pinned public repository")
	}
	plan, err := reconcileDraftIdentities(repoID, draft.Candidate, threads, retained)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	plan.GenerationSHA256, plan.SnapshotID = *generation, draft.SnapshotID
	plan.Repository, plan.GitHubRepositoryID = name, githubID
	a.applyCommandJSON(true)
	if bootstrap != nil {
		bundle, err := prepareClusterBootstrap(ctx, repoID, *source, plan, draft.Candidate, projection, *bootstrap)
		if err != nil {
			return err
		}
		return a.writeOutput("delivery", bundle, false)
	}
	return a.writeOutput("delivery", plan, false)
}

func readClusterDraft(ctx context.Context, endpoint, token string, digest []byte, bytesLeft *int64) (clusterInputMeasure, error) {
	var draft clusterInputMeasure
	client := clusterInputHTTPClient(nil, bytesLeft, 4<<20)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return draft, errors.New("invalid cluster draft request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return draft, ctx.Err()
		}
		if errors.Is(err, errClusterInputBound) {
			return draft, errClusterInputBound
		}
		return draft, errors.New("cluster draft read failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return draft, fmt.Errorf("cluster draft read failed (HTTP %d)", res.StatusCode)
	}
	body, err := io.ReadAll(res.Body)
	sum := sha256.Sum256(body)
	if err != nil || !bytes.Equal(sum[:], digest) {
		return draft, errors.New("cluster draft digest does not match the requested generation")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&draft) != nil || decoder.Decode(new(any)) != io.EOF || !strings.HasPrefix(draft.SnapshotID, "pg-gitcrawl-current-v1:") ||
		!clusterCacheSourceID.MatchString(draft.InputArchive) || draft.SourceCoverage != "unverified" || draft.Candidate == nil || draft.Candidate.Profile != "gitcrawl-durable-cluster-candidate-v1" ||
		draft.Candidate.ScoredThreads < 0 || draft.Candidate.ScoredThreads > 10000 || draft.Candidate.Groups == nil || len(draft.Candidate.Groups) > draft.Candidate.ScoredThreads {
		return clusterInputMeasure{}, errors.New("invalid retained cluster draft")
	}
	return draft, nil
}

func selectedDraftThreads(ctx context.Context, r *clusterInputReader, repoID int64, draft *clusterGraphCandidate, projection map[int64]store.NativeClusterContextThread) (map[int64]store.ClusterThreadIdentity, error) {
	ids := make([]int64, 0, draft.ScoredThreads)
	seen := make(map[int64]bool, draft.ScoredThreads)
	for _, group := range draft.Groups {
		for _, member := range group.Members {
			if member.ThreadID <= 0 || seen[member.ThreadID] || len(ids) == draft.ScoredThreads {
				return nil, errClusterInputRows
			}
			ids = append(ids, member.ThreadID)
			seen[member.ThreadID] = true
		}
	}
	if len(ids) != draft.ScoredThreads {
		return nil, errClusterInputRows
	}
	slices.Sort(ids)
	out := make(map[int64]store.ClusterThreadIdentity, len(ids))
	for chunk := range slices.Chunk(ids, 128) {
		allowed := make(map[int64]bool, len(chunk))
		values := make([]string, 0, len(chunk))
		for _, id := range chunk {
			allowed[id] = true
			values = append(values, strconv.FormatInt(id, 10))
		}
		err := r.pages(ctx, remote.QueryRequest{Name: "gitcrawl.threads.current", Args: map[string]any{"ids": values}}, func(page remote.QueryResult) error {
			rows, err := remoteFullThreads(page)
			if err != nil {
				return errClusterInputRows
			}
			for _, row := range rows {
				if !allowed[row.ID] || row.RepoID != repoID || row.State != "open" || row.ClosedAtLocal != "" || row.GitHubID == "" || row.Kind != "issue" && row.Kind != "pull_request" {
					return errClusterInputRows
				}
				delete(allowed, row.ID)
				out[row.ID] = store.ClusterThreadIdentity{ID: row.ID, Number: row.Number, Kind: row.Kind, GitHubID: row.GitHubID}
			}
			if projection != nil {
				return readClusterBootstrapProjection(projection, page, rows)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if len(allowed) != 0 {
			return nil, errors.New("cluster draft members are missing from the pinned archive")
		}
	}
	return out, nil
}
