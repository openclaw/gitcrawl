package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/remotedelivery"
)

func (a *App) runClusterBootstrapDelivery(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("delivery deliver-cluster-bootstrap", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bundlePath := fs.String("bundle", "", "absolute path to the reviewed bootstrap envelope")
	bundleSHA := fs.String("bundle-sha256", "", "reviewed envelope SHA-256")
	origin := fs.String("origin", "", "guarded cluster publisher origin")
	archive := fs.String("archive", "", "registered cluster archive")
	binding := fs.String("binding", "", "registered cluster binding")
	repository := fs.String("repo", "", "admitted owner/repository")
	generation := fs.String("generation", "", "reviewed PostgreSQL draft digest")
	candidateEndpoint := fs.String("candidate-endpoint", "", "dedicated draft reader origin")
	candidateTokenEnv := fs.String("candidate-token-env", "", "draft reader credential environment variable")
	publisherTokenEnv := fs.String("token-env", "", "cluster publisher credential environment variable")
	maxParts := fs.Int("max-parts", 0, "positive request bound covering the full publish attempt")
	maxRows := fs.Int64("max-rows", 0, "positive bundle row bound")
	maxBytes := fs.Int64("max-encoded-bytes", 0, "positive decoded bundle byte bound")
	readBytes := fs.Int64("max-read-bytes", 0, "positive draft and primary verification response bound")
	timeout := fs.Duration("timeout", 0, "positive operation deadline")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printCommandUsage("delivery")
		}
		return usageErr(errors.New("invalid cluster bootstrap delivery flags"))
	}
	_, _, repoErr := parseOwnerRepo(*repository)
	publisher, publisherErr := remoteAccessEndpoint(*origin)
	candidate, candidateErr := remoteAccessEndpoint(*candidateEndpoint)
	draftHash, draftErr := hex.DecodeString(*generation)
	bundleHash, bundleErr := hex.DecodeString(*bundleSHA)
	if fs.NArg() != 0 || repoErr != nil || publisherErr != nil || candidateErr != nil || draftErr != nil || len(draftHash) != sha256.Size ||
		hex.EncodeToString(draftHash) != *generation || bundleErr != nil || len(bundleHash) != sha256.Size || hex.EncodeToString(bundleHash) != *bundleSHA ||
		!filepath.IsAbs(*bundlePath) || filepath.Clean(*bundlePath) != *bundlePath || !clusterCacheSourceID.MatchString(*archive) || *binding == "" ||
		!validAccessEnvName(*candidateTokenEnv) || !validAccessEnvName(*publisherTokenEnv) || *candidateTokenEnv == *publisherTokenEnv ||
		*maxParts <= 0 || *maxParts > remote.MaxSeedChunks+2 || *maxRows <= 0 || *maxBytes <= 0 || *readBytes <= 0 || *timeout <= 0 {
		return usageErr(errors.New("deliver-cluster-bootstrap requires explicit bundle and draft digests, repository, source, binding, reader and publisher origins and credential names, and positive bounds"))
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	bundle, err := readApprovedClusterBootstrap(ctx, *bundlePath, *bundleSHA, remotedelivery.ClusterStageLimits{MaxRows: *maxRows, MaxEncodedBytes: *maxBytes})
	if err != nil {
		return clusterStageError(err)
	}
	reg := bundle.State.Registration
	if !strings.EqualFold(reg.Repository, *repository) || reg.Archive != *archive || reg.BindingID != *binding || bundle.State.PartCount > *maxParts {
		return errors.New("cluster bootstrap does not match the requested destination or part bound")
	}
	readToken := os.Getenv(*candidateTokenEnv)
	if !validClusterCacheToken(readToken) {
		return errors.New("candidate reader credential is invalid or missing")
	}
	left := *readBytes
	draft, err := readClusterDraft(ctx, candidate.JoinPath("v1", "apps", "gitcrawl", "archives", *archive, "cluster-candidates", *generation).String(), readToken, draftHash, &left)
	if err != nil {
		return err
	}
	if !bootstrapMatchesDraft(bundle, draft) {
		return errors.New("cluster bootstrap does not match the reviewed PostgreSQL draft")
	}
	cfg, _, err := a.loadConfigOrDefault()
	if err != nil {
		return err
	}
	cfg.Remote.Normalize()
	if cfg.Remote.Archive != draft.InputArchive {
		return errors.New("cluster bootstrap draft does not match the configured primary archive")
	}
	primary, err := a.remoteClientWithResponseBudget(cfg, &left)
	if err != nil {
		return err
	}
	r := clusterInputReader{client: primary, archive: cfg.Remote.Archive, pin: draft.SnapshotID, rowsLeft: 1, requestsLeft: 1}
	repoID, _, githubID, err := r.repository(ctx, *repository)
	if err != nil {
		return err
	}
	if repoID != bundle.State.RepositoryID || githubID != bundle.State.GitHubRepositoryID {
		return errors.New("cluster bootstrap repository binding differs from the pinned primary source")
	}
	// Resolve and send the publisher credential only in the qualified transport.
	token := clusterBootstrapToken{name: *publisherTokenEnv, readerToken: readToken}
	result, err := bundle.Deliver(ctx, publisher.String(), token, nil, *maxParts)
	if errors.Is(err, remotedelivery.ErrClusterBootstrapContract) || errors.Is(err, remote.ErrMissingToken) {
		return err
	}
	a.applyCommandJSON(true)
	if err != nil {
		if writeErr := a.writeOutput("delivery", deliveryOutput{Status: "partial", Receipts: result.Receipts}, false); writeErr != nil {
			return writeErr
		}
		return clusterStageError(err)
	}
	bundle.State.Receipts = result.Receipts
	bundle.State.BeginSequence = 1
	return a.writeOutput("delivery", clusterStateOutput(bundle.State), false)
}

type clusterBootstrapToken struct {
	name        string
	readerToken string
}

func (t clusterBootstrapToken) Token(context.Context) (string, error) {
	value := os.Getenv(t.name)
	if !validClusterCacheToken(value) || value == t.readerToken {
		return "", remote.ErrMissingToken
	}
	return value, nil
}

func readApprovedClusterBootstrap(ctx context.Context, path, expected string, limits remotedelivery.ClusterStageLimits) (remotedelivery.ClusterBootstrapDelivery, error) {
	var empty remotedelivery.ClusterBootstrapDelivery
	entry, err := os.Stat(path)
	if err != nil {
		return empty, err
	}
	if !entry.Mode().IsRegular() {
		return empty, remotedelivery.ErrClusterOutbox
	}
	file, err := os.Open(path)
	if err != nil {
		return empty, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return empty, remotedelivery.ErrClusterOutbox
	}
	digest := sha256.New()
	bundle, err := remotedelivery.ReadClusterBundle(ctx, io.TeeReader(file, digest), limits)
	if err != nil {
		return empty, err
	}
	if hex.EncodeToString(digest.Sum(nil)) != expected {
		return empty, remotedelivery.ErrClusterOutbox
	}
	return remotedelivery.InspectClusterBootstrap(ctx, bundle, limits)
}

func bootstrapMatchesDraft(bundle remotedelivery.ClusterBootstrapDelivery, draft clusterInputMeasure) bool {
	if bundle.Pin != draft.SnapshotID || bundle.State.GitHubRepositoryID != draft.GitHubRepositoryID ||
		!strings.EqualFold(bundle.State.Registration.Repository, draft.Repository) || bundle.State.Registration.Archive != draft.Candidate.CacheSource {
		return false
	}
	byRepresentative := make(map[int64][]int64, len(draft.Candidate.Groups))
	for _, group := range draft.Candidate.Groups {
		if _, exists := byRepresentative[group.Representative]; exists || len(group.Members) == 0 {
			return false
		}
		members := make([]int64, 0, len(group.Members))
		for _, member := range group.Members {
			members = append(members, member.ThreadID)
		}
		slices.Sort(members)
		byRepresentative[group.Representative] = members
	}
	for _, group := range bundle.Groups {
		slices.Sort(group.Members)
		if !slices.Equal(group.Members, byRepresentative[group.Representative]) {
			return false
		}
		delete(byRepresentative, group.Representative)
	}
	// The independently approved envelope selects only groups allowed by the
	// prepared reconciliation. The stored draft can still contain held groups.
	return true
}
