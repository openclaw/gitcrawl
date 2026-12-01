package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/openclaw/gitcrawl/internal/store"
)

const (
	clusterVectorLookupSize  = 64
	maxClusterCandidateEdges = 250_000
)

var clusterCacheSourceID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type clusterCandidateOptions struct {
	endpoint, source, tokenEnv, provider string
	retainedDB, publisherTokenEnv        string
	maxThreads                           int
}

func clusterCandidateFlags(fs *flag.FlagSet) *clusterCandidateOptions {
	o := new(clusterCandidateOptions)
	fs.StringVar(&o.endpoint, "vector-cache-endpoint", "", "dedicated vector cache HTTP origin")
	fs.StringVar(&o.source, "vector-cache-source", "", "admitted cluster source ID")
	fs.StringVar(&o.tokenEnv, "vector-cache-token-env", "", "environment variable with the vector cache reader credential")
	fs.StringVar(&o.provider, "vector-provider", "openai", "exact vector cache provider key")
	fs.StringVar(&o.retainedDB, "import-retained-vectors-from", "", "absolute path to a qualified retained Gitcrawl archive")
	fs.StringVar(&o.publisherTokenEnv, "vector-cache-publisher-token-env", "", "environment variable with the vector cache publishing credential")
	fs.IntVar(&o.maxThreads, "max-threads", 0, "maximum retained threads to score (1..10000)")
	return o
}

type clusterVectorLookupKey struct {
	Basis      string `json:"basis"`
	Provider   string `json:"provider"`
	Model      string `json:"model"`
	Dimensions int    `json:"dimensions"`
}

type clusterGraphCandidate struct {
	Profile        string                  `json:"profile"`
	Provider       string                  `json:"vector_provider"`
	CacheSource    string                  `json:"vector_cache_source"`
	VectorsSHA256  string                  `json:"vectors_sha256"`
	UniqueHits     int                     `json:"unique_vector_hits"`
	UniqueMisses   int                     `json:"unique_vector_misses"`
	Imported       int                     `json:"imported_vectors,omitempty"`
	ScoredThreads  int                     `json:"scored_threads"`
	MissingThreads int                     `json:"missing_threads"`
	Edges          int                     `json:"edges"`
	Groups         []clusterCandidateGroup `json:"groups"`
}

type clusterCandidateGroup struct {
	Key            string                   `json:"key"`
	Type           string                   `json:"type"`
	Representative int64                    `json:"representative_thread_id,string"`
	Members        []clusterCandidateMember `json:"members"`
}

type clusterCandidateMember struct {
	ThreadID int64    `json:"thread_id,string"`
	Role     string   `json:"role"`
	Score    *float64 `json:"score_to_representative,omitempty"`
}

type clusterCandidateBuilder struct {
	lookupURL, source, token string
	storeURL, publishToken   string
	retainedDB               string
	responseBytesLeft        *int64
	client                   *http.Client
	key                      clusterVectorLookupKey
	repoID                   int64
	threads                  map[int64]store.Thread
	order                    []int64
	hashes                   map[int64]string
}

func newClusterCandidateBuilder(o clusterCandidateOptions, model string, dimensions int, bytesLeft *int64) (*clusterCandidateBuilder, error) {
	u, err := remoteAccessEndpoint(o.endpoint)
	if err != nil || !clusterCacheSourceID.MatchString(o.source) || !validAccessEnvName(o.tokenEnv) ||
		o.maxThreads < 1 || o.maxThreads > 10000 || dimensions < 1 || dimensions > 4096 || o.provider == "" {
		return nil, errors.New("cluster candidate requires vector cache endpoint, source and reader credential name, compatible model dimensions and max-threads in 1..10000")
	}
	token := os.Getenv(o.tokenEnv)
	if !validClusterCacheToken(token) {
		return nil, errors.New("vector cache reader credential is invalid or missing")
	}
	var publishToken string
	if o.retainedDB != "" || o.publisherTokenEnv != "" {
		if !filepath.IsAbs(o.retainedDB) || filepath.Clean(o.retainedDB) != o.retainedDB || !validAccessEnvName(o.publisherTokenEnv) {
			return nil, errors.New("retained vector import requires both an absolute source archive path and a publisher credential name")
		}
		publishToken = os.Getenv(o.publisherTokenEnv)
		if !validClusterCacheToken(publishToken) || publishToken == token {
			return nil, errors.New("vector cache publisher credential must be valid and distinct from the reader credential")
		}
	}
	client := clusterInputHTTPClient(nil, bytesLeft, 4<<20)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	api := u.JoinPath("v1", "apps", "gitcrawl", "archives", o.source, "cluster-vectors")
	return &clusterCandidateBuilder{
		lookupURL: api.JoinPath("lookup").String(), storeURL: api.JoinPath("store").String(), publishToken: publishToken, retainedDB: o.retainedDB,
		responseBytesLeft: bytesLeft,
		source:            o.source, token: token, client: client,
		key:     clusterVectorLookupKey{Basis: clusterInputBasis, Provider: o.provider, Model: model, Dimensions: dimensions},
		threads: make(map[int64]store.Thread), hashes: make(map[int64]string),
	}, nil
}

func validClusterCacheToken(token string) bool {
	return token != "" && len(token) <= 16384 && strings.IndexFunc(token, func(r rune) bool { return r < '!' || r > '~' }) < 0
}

func (g *clusterCandidateBuilder) add(thread store.Thread, hash string) {
	g.repoID = thread.RepoID
	g.threads[thread.ID] = thread
	g.hashes[thread.ID] = hash
	g.order = append(g.order, thread.ID)
}

func (g *clusterCandidateBuilder) build(ctx context.Context, r *clusterInputReader, repository, githubRepoID string) (*clusterGraphCandidate, error) {
	hashes := make([]string, 0, len(g.order))
	seen := make(map[string]bool, len(g.order))
	for _, id := range g.order {
		h := g.hashes[id]
		if !seen[h] {
			hashes = append(hashes, h)
			seen[h] = true
		}
	}
	out := &clusterGraphCandidate{
		Profile: "gitcrawl-durable-cluster-candidate-v1", Provider: g.key.Provider, CacheSource: g.source,
		Groups: []clusterCandidateGroup{},
	}
	vectors := make(map[string][]float64, len(hashes))
	for chunk := range slices.Chunk(hashes, clusterVectorLookupSize) {
		if r.requestsLeft == 0 {
			return nil, errClusterInputBound
		}
		r.requestsLeft--
		found, err := g.lookup(ctx, repository, githubRepoID, chunk)
		if err != nil {
			return nil, err
		}
		if len(found) > r.rowsLeft {
			return nil, errClusterInputBound
		}
		r.rowsLeft -= len(found)
		for hash, values := range found {
			vectors[hash] = values
		}
	}
	var imported []string
	if g.retainedDB != "" {
		var err error
		imported, err = g.retainedVectors(ctx, repository, githubRepoID, r, vectors)
		if err != nil {
			return nil, err
		}
	}
	digest := sha256.New()
	encoded := make([]byte, 0, 8*g.key.Dimensions)
	for _, hash := range hashes {
		if values, ok := vectors[hash]; ok {
			digest.Write([]byte(hash))
			digest.Write(appendClusterVector(encoded[:0], values))
		}
	}
	out.VectorsSHA256 = hex.EncodeToString(digest.Sum(nil))
	out.UniqueHits, out.UniqueMisses = len(vectors), len(hashes)-len(vectors)
	stored := make([]store.ThreadVector, 0, len(g.order))
	for _, id := range g.order {
		if hit, exists := vectors[g.hashes[id]]; exists {
			stored = append(stored, store.ThreadVector{ThreadID: id, Vector: hit})
		}
	}
	out.ScoredThreads, out.MissingThreads = len(stored), len(g.order)-len(stored)
	groups, edges, err := buildClusterGraph(ctx, g.repoID, repository, g.threads, stored, clusterBuildOptions{
		Threshold: defaultClusterThreshold, MaxCandidateEdges: maxClusterCandidateEdges,
	})
	if err != nil {
		return nil, err
	}
	out.Edges = edges
	for _, group := range groups {
		candidate := clusterCandidateGroup{Key: group.StableKey, Type: group.ClusterType, Representative: group.RepresentativeThreadID}
		for _, member := range group.Members {
			candidate.Members = append(candidate.Members, clusterCandidateMember{member.ThreadID, member.Role, member.ScoreToRepresentative})
		}
		out.Groups = append(out.Groups, candidate)
	}
	if err := g.publishRetainedVectors(ctx, r, imported, vectors); err != nil {
		return nil, err
	}
	out.Imported = len(imported)
	return out, nil
}

func (g *clusterCandidateBuilder) lookup(ctx context.Context, repository, githubRepoID string, hashes []string) (map[string][]float64, error) {
	payload, err := json.Marshal(struct {
		clusterVectorLookupKey
		Hashes []string `json:"content_hashes"`
	}{g.key, hashes})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.lookupURL, bytes.NewReader(payload))
	if err != nil {
		return nil, errors.New("invalid vector cache request")
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := g.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, errClusterInputBound) {
			return nil, errClusterInputBound
		}
		return nil, errors.New("vector cache transport failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("vector cache request failed (HTTP %d)", res.StatusCode)
	}
	var result struct {
		clusterVectorLookupKey
		Archive      string               `json:"archive"`
		Repository   string               `json:"repository"`
		GitHubRepoID string               `json:"github_repo_id"`
		Vectors      []clusterCacheVector `json:"vectors"`
	}
	d := json.NewDecoder(res.Body)
	if d.Decode(&result) != nil || d.Decode(new(any)) != io.EOF || result.Archive != g.source ||
		!strings.EqualFold(result.Repository, repository) || result.GitHubRepoID != githubRepoID ||
		result.clusterVectorLookupKey != g.key || result.Vectors == nil || len(result.Vectors) > len(hashes) {
		return nil, errors.New("vector cache reply differs from the requested repository or key")
	}
	wanted := make(map[string]bool, len(hashes))
	for _, hash := range hashes {
		wanted[hash] = true
	}
	out := make(map[string][]float64, len(result.Vectors))
	for _, hit := range result.Vectors {
		if !wanted[hit.Hash] || len(hit.Raw) != g.key.Dimensions*8 {
			return nil, errors.New("vector cache returned an unrequested or invalid vector")
		}
		delete(wanted, hit.Hash)
		values := make([]float64, g.key.Dimensions)
		nonzero := false
		for i := range values {
			x := math.Float64frombits(binary.LittleEndian.Uint64(hit.Raw[i*8 : i*8+8]))
			if math.IsInf(x, 0) || math.IsNaN(x) {
				return nil, errors.New("vector cache returned nonfinite values")
			}
			values[i] = x
			nonzero = nonzero || x != 0
		}
		if !nonzero {
			return nil, errors.New("vector cache returned a zero vector")
		}
		out[hit.Hash] = values
	}
	return out, nil
}
