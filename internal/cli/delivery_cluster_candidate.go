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
	maxThreads                           int
}

func clusterCandidateFlags(fs *flag.FlagSet) *clusterCandidateOptions {
	o := new(clusterCandidateOptions)
	fs.StringVar(&o.endpoint, "vector-cache-endpoint", "", "dedicated vector cache HTTP origin")
	fs.StringVar(&o.source, "vector-cache-source", "", "admitted cluster source ID")
	fs.StringVar(&o.tokenEnv, "vector-cache-token-env", "", "environment variable with the vector cache reader credential")
	fs.StringVar(&o.provider, "vector-provider", "openai", "exact vector cache provider key")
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
	if token == "" || len(token) > 16384 || strings.IndexFunc(token, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return nil, errors.New("vector cache reader credential is invalid or missing")
	}
	client := clusterInputHTTPClient(nil, bytesLeft, 4<<20)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &clusterCandidateBuilder{
		lookupURL: u.JoinPath("v1", "apps", "gitcrawl", "archives", o.source, "cluster-vectors", "lookup").String(),
		source:    o.source, token: token, client: client,
		key:     clusterVectorLookupKey{Basis: clusterInputBasis, Provider: o.provider, Model: model, Dimensions: dimensions},
		threads: make(map[int64]store.Thread), hashes: make(map[int64]string),
	}, nil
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
	digest := sha256.New()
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
		for _, hash := range chunk {
			if hit, exists := found[hash]; exists {
				vectors[hash] = hit.values
				digest.Write([]byte(hash))
				digest.Write(hit.raw)
			}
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
	return out, nil
}

type clusterCachedVector struct {
	raw    []byte
	values []float64
}

func (g *clusterCandidateBuilder) lookup(ctx context.Context, repository, githubRepoID string, hashes []string) (map[string]clusterCachedVector, error) {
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
		Archive      string `json:"archive"`
		Repository   string `json:"repository"`
		GitHubRepoID string `json:"github_repo_id"`
		Vectors      []struct {
			Hash  string `json:"content_hash"`
			Bytes []byte `json:"vector_f64le"`
		} `json:"vectors"`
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
	out := make(map[string]clusterCachedVector, len(result.Vectors))
	for _, hit := range result.Vectors {
		if !wanted[hit.Hash] || len(hit.Bytes) != g.key.Dimensions*8 {
			return nil, errors.New("vector cache returned an unrequested or invalid vector")
		}
		delete(wanted, hit.Hash)
		values := make([]float64, g.key.Dimensions)
		nonzero := false
		for i := range values {
			x := math.Float64frombits(binary.LittleEndian.Uint64(hit.Bytes[i*8 : i*8+8]))
			if math.IsInf(x, 0) || math.IsNaN(x) {
				return nil, errors.New("vector cache returned nonfinite values")
			}
			values[i] = x
			nonzero = nonzero || x != 0
		}
		if !nonzero {
			return nil, errors.New("vector cache returned a zero vector")
		}
		out[hit.Hash] = clusterCachedVector{raw: hit.Bytes, values: values}
	}
	return out, nil
}
