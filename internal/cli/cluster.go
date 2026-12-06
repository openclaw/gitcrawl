package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/openclaw/gitcrawl/internal/store"
)

type clusterElectionRetry struct{}

func (a *App) runCluster(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	thresholdRaw := fs.String("threshold", fmt.Sprintf("%.2f", defaultClusterThreshold), "minimum cosine score")
	minSizeRaw := fs.String("min-size", "1", "minimum cluster member count")
	maxClusterSizeRaw := fs.String("max-cluster-size", strconv.Itoa(defaultClusterMaxSize), "maximum members per generated cluster")
	fanoutRaw := fs.String("k", strconv.Itoa(defaultClusterFanout), "nearest-neighbor fanout per thread")
	crossKindThresholdRaw := fs.String("cross-kind-threshold", fmt.Sprintf("%.2f", defaultCrossKindMinScore), "minimum score for issue/pull request edges")
	limitRaw := fs.String("limit", "", "maximum vector rows to cluster")
	model := fs.String("model", "", "embedding model")
	basis := fs.String("basis", "", "embedding basis")
	includeClosed := fs.Bool("include-closed", false, "include closed issue and pull request vectors")
	consumerPolicy := fs.String("consumer-exclusions", "", "native cluster consumer-exclusions file")
	strictVectors := fs.Bool("strict-vectors", false, "require complete fresh configured vectors before clustering")
	jsonOut := fs.Bool("json", false, "write JSON output")
	if err := fs.Parse(normalizeCommandArgs(args, map[string]bool{"threshold": true, "min-size": true, "max-cluster-size": true, "k": true, "cross-kind-threshold": true, "limit": true, "model": true, "basis": true, "consumer-exclusions": true})); err != nil {
		return usageErr(err)
	}
	a.applyCommandJSON(*jsonOut)
	if fs.NArg() != 1 {
		return usageErr(fmt.Errorf("cluster requires owner/repo"))
	}
	owner, repoName, err := parseOwnerRepo(fs.Arg(0))
	if err != nil {
		return usageErr(err)
	}
	threshold, err := parseOptionalFloat(*thresholdRaw)
	if err != nil {
		return usageErr(err)
	}
	if threshold <= 0 || threshold > 1 {
		return usageErr(fmt.Errorf("cluster requires --threshold between 0 and 1"))
	}
	minSize, err := parseOptionalPositiveInt(*minSizeRaw)
	if err != nil {
		return usageErr(err)
	}
	if minSize <= 0 {
		minSize = 2
	}
	maxClusterSize, fanout, crossKindThreshold, err := parseClusterShapeOptions("cluster", *maxClusterSizeRaw, *fanoutRaw, *crossKindThresholdRaw)
	if err != nil {
		return err
	}
	limit, err := parseOptionalPositiveInt(*limitRaw)
	if err != nil {
		return usageErr(err)
	}
	rt, err := a.openLocalRuntime(ctx)
	if err != nil {
		return err
	}
	defer rt.Store.Close()
	repo, err := rt.repository(ctx, owner, repoName)
	if err != nil {
		return err
	}
	req := nativeClusterRequest{Shape: clusterBuildOptions{Threshold: threshold, MinSize: minSize, MaxClusterSize: maxClusterSize, Fanout: fanout, CrossKindThreshold: crossKindThreshold}, Limit: limit, Model: *model, Basis: *basis, Closed: *includeClosed, Strict: *strictVectors, Consumer: *consumerPolicy}
	return a.runClusterStage(ctx, rt, repo, req, func(out map[string]any) error { return a.writeOutput("cluster", out, true) })
}

type nativeClusterRequest struct {
	Shape                  clusterBuildOptions
	Limit                  int
	Model, Basis, Consumer string
	Closed, Strict         bool
}

func (a *App) runClusterStage(ctx context.Context, rt localRuntime, repo store.Repository, req nativeClusterRequest, emit func(map[string]any) error) error {
	owner, repoName, e := parseOwnerRepo(repo.FullName)
	if e != nil {
		return e
	}
	threshold, minSize, maxClusterSize, fanout, crossKindThreshold := req.Shape.Threshold, req.Shape.MinSize, req.Shape.MaxClusterSize, req.Shape.Fanout, req.Shape.CrossKindThreshold
	limit := req.Limit
	var err error
	query := store.ThreadVectorQuery{
		RepoID:        repo.ID,
		Model:         firstNonEmpty(strings.TrimSpace(req.Model), rt.Config.OpenAI.EmbedModel),
		Basis:         firstNonEmpty(strings.TrimSpace(req.Basis), rt.Config.EmbeddingBasis),
		IncludeClosed: req.Closed,
	}
	enrolled, protected, e := rt.Store.EnrolledClusterOwner(ctx, repo.ID, query.Model, query.Basis)
	if e != nil {
		return e
	}
	var vectors, freshVectors []store.ThreadVector
	var coverage clusterVectorCoverage
	var proof store.EnrolledClusterAdmission
	var verifiedThreads map[int64]store.Thread
	options := clusterBuildOptions{Threshold: threshold, MinSize: minSize, MaxClusterSize: maxClusterSize, Fanout: fanout, CrossKindThreshold: crossKindThreshold}
	canonical := enrolled && query.Basis == "title_original" && limit == 0 && minSize == 1 && !req.Closed
	loadPolicy := func(st *store.Store) (store.ClusterConsumerPolicy, error) {
		home, e := os.UserHomeDir()
		if e != nil {
			return store.ClusterConsumerPolicy{}, e
		}
		owner := filepath.Join(home, ".local", "share", "gitcrawl", "embedding-producer", "consumer-exclusions.json")
		raw, e := os.ReadFile(owner)
		if e != nil {
			return store.ClusterConsumerPolicy{}, e
		}
		current, e := store.ParseClusterConsumerPolicy(raw)
		if e != nil {
			return current, e
		}
		if req.Consumer != "" && filepath.Clean(req.Consumer) != filepath.Clean(owner) {
			extra, e := os.ReadFile(req.Consumer)
			if e != nil {
				return current, e
			}
			additional, e := store.ParseClusterConsumerPolicy(extra)
			if e != nil {
				return current, e
			}
			current = current.Including(additional)
		}
		current.Physical, e = orgArchiveIdentity(st.Path())
		if e == nil && enrolled {
			e = a.verifyClusterDescriptor(ctx, st, rt.Config, repo.ID, current.Physical)
		}
		return current, e
	}
	prepare := func(st *store.Store) error {
		var e error
		vectors, e = st.ListThreadVectorsFiltered(ctx, query)
		if e != nil {
			return e
		}
		coverage, freshVectors, e = evaluateClusterVectorCoverage(ctx, st, query, vectors)
		if e != nil {
			return e
		}
		if canonical && len(freshVectors) > 0 {
			algorithm := fmt.Sprintf("gitcrawl.native-cluster.v1/model=%s/basis=%s/threshold=%g/cross=%g/k=%d/max=%d/min=%d", query.Model, query.Basis, threshold, crossKindThreshold, fanout, maxClusterSize, minSize)
			policy, e := loadPolicy(st)
			if e != nil {
				return e
			}
			algorithm += fmt.Sprintf("/retire=%t", strings.TrimSpace(req.Model) == "" && strings.TrimSpace(req.Basis) == "")
			proof, e = st.ReadEnrolledClusterAdmission(ctx, repo.ID, query.Model, query.Basis, algorithm, policy)
			if errors.Is(e, store.ErrUnreadyClusterSource) || errors.Is(e, store.ErrUnreadyClusterVector) {
				proof = store.EnrolledClusterAdmission{}
				return nil
			}
			if e != nil {
				return e
			}
			if len(proof.SourceScope.Blocked) > 0 {
				permitted := freshVectors[:0]
				for _, v := range freshVectors {
					if !proof.SourceScope.Blocked[v.ThreadID] {
						permitted = append(permitted, v)
					}
				}
				freshVectors = permitted
				if len(permitted) != len(proof.Selected) {
					return errors.New("qualified available cluster vector set changed")
				}
				coverage.NativeEligible = proof.SourceScope.Scope.Population.NativeEligible
				coverage.ProviderUnavailable = proof.SourceScope.Scope.Population.UnavailableInScope
				coverage.Eligible = len(permitted)
				coverage.Covered = len(permitted)
				coverage.Fresh = len(permitted)
				coverage.Missing = 0
				coverage.Stale = 0
				coverage.MissingInput = 0
				coverage.Complete = true
			}
			verifiedThreads, e = st.ThreadsByIDs(ctx, repo.ID, proof.Selected)
		}
		return e
	}
	var previewMembers map[int64]bool
	var previewPolicy store.ClusterConsumerPolicy
	prepareScope := func(tx *store.Store) error {
		if e := prepare(tx); e != nil {
			return e
		}
		if (enrolled || protected) && proof.InputSHA256 == "" {
			policy, e := loadPolicy(tx)
			if e != nil {
				return e
			}
			previewPolicy = policy
			previewMembers, e = tx.ClusterPreviewMembers(ctx, repo.ID, repo.FullName, query.IncludeClosed, policy)
			if e != nil {
				return e
			}
			vs := vectors[:0]
			for _, v := range vectors {
				if previewMembers[v.ThreadID] {
					vs = append(vs, v)
				}
			}
			vectors = vs
			coverage, freshVectors, e = evaluatePermittedClusterVectors(ctx, tx, query, vectors, previewMembers)
			return e
		}
		return nil
	}
	if canonical || enrolled || protected {
		err = rt.Store.WithTx(ctx, prepareScope)
	} else {
		err = prepare(rt.Store)
	}
	if err != nil {
		return err
	}
	partial := limit > 0
	if req.Strict {
		if err := requireCompleteClusterVectorCoverage(owner, repoName, query, coverage, len(freshVectors), partial); err != nil {
			return err
		}
	}
	vectors = freshVectors
	if len(vectors) == 0 && !enrolled && !protected && !req.Strict && strings.TrimSpace(req.Model) == "" && strings.TrimSpace(req.Basis) == "" {
		fallbackQuery := store.ThreadVectorQuery{RepoID: repo.ID, IncludeClosed: req.Closed}
		fallbackVectors, err := rt.Store.ListThreadVectorsFiltered(ctx, fallbackQuery)
		if err != nil {
			return err
		}
		if len(fallbackVectors) > 0 {
			query = fallbackQuery
			vectors, err = freshFallbackClusterVectors(ctx, rt.Store, fallbackQuery, fallbackVectors)
			if err != nil {
				return err
			}
			coverage.Fallback = true
		}
	}
	availableFresh := len(vectors)
	if limit > 0 && len(vectors) > limit {
		vectors = vectors[:limit]
	}
	coverage.Processed = len(vectors)
	coverage.Partial = coverage.Fallback || !coverage.Complete || len(vectors) < availableFresh
	if coverage.Partial {
		coverage.Complete = false
	}
	retireMissing := minSize <= 1 && limit == 0 && strings.TrimSpace(req.Model) == "" && strings.TrimSpace(req.Basis) == "" && !req.Closed && coverage.Complete
	options.RetireMissing = retireMissing
	var clusterResult clusterRepositoryResult
	var qualified *store.EnrolledClusterPublished
	computedOnly := false
	if proof.InputSHA256 != "" {
		inputs, edges, e := buildQualifiedClusterInputs(repo.ID, repo.FullName, vectors, verifiedThreads, options)
		if e != nil {
			return e
		}
		published, e := rt.Store.PublishEnrolledClusters(ctx, proof, inputs, retireMissing, loadPolicy)
		if e != nil {
			return e
		}
		qualified = &published
		clusterResult = clusterRepositoryResult{EdgeCount: edges, ClusterCount: published.ClusterCount, MemberCount: published.MemberCount, RunID: published.RunID}
	} else if protected || enrolled {
		// A filtered or incomplete graph is still useful to the operator.
		// Its results must not overwrite the authoritative selected native
		// generation or claim a complete identity reconciliation.
		inputs, edges, e := buildDurableClusterInputs(ctx, rt.Store, repo.ID, vectors, options)
		if e != nil {
			return e
		}
		clusterResult.EdgeCount = edges
		clusterResult.ClusterCount = len(inputs)
		for _, v := range inputs {
			clusterResult.MemberCount += len(v.Members)
		}
		computedOnly = true
	} else {
		clusterResult, err = clusterRepository(ctx, rt.Store, repo.ID, vectors, options)
		computedOnly = clusterResult.ComputedOnly
	}

	if err != nil {
		return err
	}
	out := map[string]any{
		"repository":      repo.FullName,
		"threshold":       threshold,
		"cross_kind":      crossKindThreshold,
		"min_size":        minSize,
		"max_size":        maxClusterSize,
		"k":               fanout,
		"vector_count":    len(vectors),
		"edge_count":      clusterResult.EdgeCount,
		"cluster_count":   clusterResult.ClusterCount,
		"member_count":    clusterResult.MemberCount,
		"run_id":          clusterResult.RunID,
		"vector_coverage": coverage,
	}
	if qualified != nil {
		out["candidate_generation_id"] = qualified.GenerationID
		out["selected_candidate_generation_id"] = qualified.SelectedGenerationID
		out["computed_cluster_count"] = qualified.ComputedClusters
		out["computed_member_count"] = qualified.ComputedMembers
		out["cluster_scope"] = qualified.Scope
		out["model"] = proof.Model
		out["basis"] = proof.Basis
		out["dimensions"] = proof.Dimensions
	}
	if computedOnly {
		if previewMembers == nil {
			// Another source process can elect this owner between initial
			// discovery and the guarded write. Recompute once under its actual
			// current visibility and exclusions before returning any counts.
			if ctx.Value(clusterElectionRetry{}) == true {
				return errors.New("cluster authority changed during preview")
			}
			return a.runClusterStage(context.WithValue(ctx, clusterElectionRetry{}, true), rt, repo, req, emit)
		}
		if previewMembers != nil {
			e := rt.Store.WithTx(ctx, func(tx *store.Store) error {
				active, e := loadPolicy(tx)
				if e != nil {
					return e
				}
				if active.Digest != previewPolicy.Digest || active.Physical != previewPolicy.Physical {
					return errors.New("native cluster preview policy changed")
				}
				open, e := tx.ClusterPreviewMembers(ctx, repo.ID, repo.FullName, query.IncludeClosed, active)
				if e != nil {
					return e
				}
				for id := range previewMembers {
					if !open[id] {
						return errors.New("native cluster preview scope changed")
					}
				}
				return nil
			})
			if e != nil {
				return e
			}
		}
		out["publication_status"] = "computed_only"
		out["model"] = query.Model
		out["basis"] = query.Basis
	}
	return emit(out)
}
