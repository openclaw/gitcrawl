package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/openclaw/gitcrawl/internal/store"
)

func TestClusterCandidateCache(t *testing.T) {
	const repository, githubID, source = "fixture/repo", "9223372036854775808", "fixture-cache"
	cached, retained, missing := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	const model = "fixture-model"
	legacy := filepath.Join(t.TempDir(), "retained.db")
	st, err := store.Open(t.Context(), legacy)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := st.UpsertRepository(t.Context(), store.Repository{FullName: repository, GitHubRepoID: githubID, RawJSON: `{"private":false}`})
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct {
		number        int
		hash, backend string
	}{{22, retained, "openai"}, {33, missing, "other"}} {
		id, err := st.UpsertThread(t.Context(), store.Thread{RepoID: repo, Number: entry.number, Kind: "issue", State: "open", LabelsJSON: "[]", AssigneesJSON: "[]"})
		if err != nil {
			t.Fatal(err)
		}
		err = st.UpsertThreadVector(t.Context(), store.ThreadVector{ThreadID: id, Basis: clusterInputBasis, Model: model, Dimensions: 2, ContentHash: entry.hash, Backend: entry.backend,
			Vector: []float64{math.Nextafter(1, 2), 0}})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_VECTOR_READER", "read-token")
	t.Setenv("TEST_VECTOR_PUBLISHER", "publish-token")
	key := clusterVectorLookupKey{Basis: clusterInputBasis, Provider: "openai", Model: model, Dimensions: 2}
	for _, mode := range []string{"ordinary", "import", "request bound", "row bound", "invalid source", "wrong archive", "wrong key", "bad vector", "duplicate vector", "unrequested vector", "zero vector", "nonfinite vector", "redirect", "rejected write", "wrong receipt"} {
		t.Run(mode, func(t *testing.T) {
			var posted atomic.Pointer[[]clusterCacheVector]
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Error("unexpected method", r.Method)
				}
				switch r.URL.Path {
				case "/v1/apps/gitcrawl/archives/fixture-cache/cluster-vectors/lookup":
					var payload struct {
						clusterVectorLookupKey
						Hashes []string `json:"content_hashes"`
					}
					if r.Header.Get("Authorization") != "Bearer read-token" || json.NewDecoder(r.Body).Decode(&payload) != nil || payload.clusterVectorLookupKey != key || strings.Join(payload.Hashes, ",") != strings.Join([]string{cached, retained, missing}, ",") {
						t.Error("wrong lookup scope or reader authority")
					}
					archive, replyKey := source, key
					vec := clusterCacheVector{Hash: cached, Raw: appendClusterVector(nil, []float64{1, 0})}
					switch mode {
					case "wrong archive":
						archive = "other"
					case "wrong key":
						replyKey.Model = "other"
					case "bad vector":
						vec.Raw = []byte{1}
					case "unrequested vector":
						vec.Hash = strings.Repeat("d", 64)
					case "zero vector":
						vec.Raw = make([]byte, 16)
					case "nonfinite vector":
						vec.Raw = appendClusterVector(nil, []float64{math.Inf(1), 0})
					case "redirect":
						w.Header().Set("Location", "/redirect-target")
						w.WriteHeader(http.StatusTemporaryRedirect)
						return
					}
					vectors := []clusterCacheVector{vec}
					if mode == "duplicate vector" {
						vectors = append(vectors, vec)
					}
					json.NewEncoder(w).Encode(struct {
						clusterVectorLookupKey
						Archive      string               `json:"archive"`
						Repository   string               `json:"repository"`
						GitHubRepoID string               `json:"github_repo_id"`
						Vectors      []clusterCacheVector `json:"vectors"`
					}{replyKey, archive, repository, githubID, vectors})
				case "/v1/apps/gitcrawl/archives/fixture-cache/cluster-vectors/store":
					var payload struct {
						clusterVectorLookupKey
						Vectors []clusterCacheVector
					}
					if r.Header.Get("Authorization") != "Bearer publish-token" || json.NewDecoder(r.Body).Decode(&payload) != nil || payload.clusterVectorLookupKey != key {
						t.Error("wrong store scope or publisher authority")
					}
					posted.Store(&payload.Vectors)
					switch mode {
					case "rejected write":
						w.WriteHeader(http.StatusConflict)
					case "wrong receipt":
						w.Write([]byte(`{"stored":0}`))
					default:
						w.Write([]byte(`{"stored":1}`))
					}
				default:
					t.Error("unexpected cache route", r.URL.Path)
				}
			}))
			defer server.Close()
			opts := clusterCandidateOptions{endpoint: server.URL, source: source, tokenEnv: "TEST_VECTOR_READER", provider: key.Provider, maxThreads: 3}
			if mode == "import" || mode == "request bound" || mode == "row bound" || mode == "invalid source" || mode == "rejected write" || mode == "wrong receipt" {
				opts.retainedDB, opts.publisherTokenEnv = legacy, "TEST_VECTOR_PUBLISHER"
			}
			if mode == "invalid source" {
				opts.retainedDB += "-missing"
			}
			budget := int64(16 << 10)
			g, err := newClusterCandidateBuilder(opts, model, 2, &budget)
			if err != nil {
				t.Fatal(err)
			}
			for idx, hash := range []string{cached, retained, missing} {
				number := 11 * (idx + 1)
				g.add(store.Thread{ID: int64(100 + idx), RepoID: 1, Kind: "issue", Number: number}, hash)
			}
			reader := clusterInputReader{rowsLeft: 10, requestsLeft: 2}
			if mode == "row bound" {
				reader.rowsLeft = 1
			}
			if mode == "request bound" {
				reader.requestsLeft = 1
			}
			result, err := g.build(t.Context(), &reader, repository, githubID)
			var written []clusterCacheVector
			if p := posted.Load(); p != nil {
				written = *p
			}
			switch mode {
			case "ordinary":
				if err != nil || result.Imported != 0 || result.MissingThreads != 2 || len(written) != 0 {
					t.Fatalf("ordinary result=%+v writes=%v err=%v", result, written, err)
				}
			case "import":
				if err != nil || result.Imported != 1 || result.MissingThreads != 1 || len(written) != 1 || written[0].Hash != retained || string(written[0].Raw) != string(appendClusterVector(nil, []float64{math.Nextafter(1, 2), 0})) {
					t.Fatalf("import result=%+v writes=%v err=%v", result, written, err)
				}
			case "request bound", "row bound":
				if !errors.Is(err, errClusterInputBound) || result != nil || len(written) != 0 {
					t.Fatalf("budget result=%+v writes=%v err=%v", result, written, err)
				}
			case "rejected write", "wrong receipt":
				if err == nil || result != nil || len(written) != 1 {
					t.Fatalf("bad receipt result=%+v writes=%v err=%v", result, written, err)
				}
			default:
				if err == nil || result != nil || len(written) != 0 {
					t.Fatalf("invalid scope result=%+v writes=%v err=%v", result, written, err)
				}
			}
		})
	}
}

func TestClusterCandidateImportRequiresSeparateCredential(t *testing.T) {
	fs := flag.NewFlagSet("fixture", flag.ContinueOnError)
	options := clusterCandidateFlags(fs)
	t.Setenv("TEST_VECTOR_TOKEN", "fixture-token")
	if err := fs.Parse([]string{"--max-threads", "3", "--vector-cache-endpoint", "http://127.0.0.1:1", "--vector-cache-source", "fixture", "--vector-cache-token-env", "TEST_VECTOR_TOKEN", "--import-retained-vectors-from", "/fixture.db"}); err != nil {
		t.Fatal(err)
	}
	budget := int64(16 << 10)
	for _, publisher := range []string{"", "TEST_VECTOR_TOKEN", "TEST_UNSET_VECTOR_TOKEN"} {
		options.publisherTokenEnv = publisher
		if _, err := newClusterCandidateBuilder(*options, "fixture-model", 2, &budget); err == nil {
			t.Fatal("import accepted missing or reused authority", publisher)
		}
	}
	t.Setenv("TEST_VECTOR_PUBLISHER", "different-token")
	options.publisherTokenEnv = "TEST_VECTOR_PUBLISHER"
	options.retainedDB = "relative.db"
	if _, err := newClusterCandidateBuilder(*options, "fixture-model", 2, &budget); err == nil {
		t.Fatal("import accepted a working-directory-dependent retained archive")
	}
}

func TestRetainedVectorPublicationBatches(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Vectors []clusterCacheVector }
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid vector publication request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		call := calls.Add(1)
		want := 1
		if call == 1 {
			want = clusterVectorLookupSize
		}
		if len(request.Vectors) != want {
			t.Errorf("batch %d has %d vectors, want %d", call, len(request.Vectors), want)
		}
		if call == 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "{\"stored\":%d}\n", want)
	}))
	defer server.Close()
	var hashes []string
	vectors := make(map[string][]float64)
	for i := 0; i <= clusterVectorLookupSize; i++ {
		hash := fmt.Sprintf("%064x", i)
		hashes = append(hashes, hash)
		vectors[hash] = []float64{1}
	}
	reader := &clusterInputReader{requestsLeft: 2}
	fullReceiptBytes := int64(len(fmt.Sprintf("{\"stored\":%d}\n", clusterVectorLookupSize)))
	budget := 2*fullReceiptBytes - 1
	b := clusterCandidateBuilder{storeURL: server.URL, publishToken: "fixture", client: clusterInputHTTPClient(nil, &budget, 4<<20), responseBytesLeft: &budget}
	if err := b.publishRetainedVectors(t.Context(), reader, hashes, vectors); !errors.Is(err, errClusterInputBound) || calls.Load() != 0 || reader.requestsLeft != 2 {
		t.Fatalf("insufficient bytes sent a request: %v, calls %d", err, calls.Load())
	}
	budget = 2 * fullReceiptBytes
	if err := b.publishRetainedVectors(t.Context(), reader, hashes, vectors); err == nil || calls.Load() != 2 {
		t.Fatalf("later batch failure was lost: %v, calls %d", err, calls.Load())
	}
	reader.requestsLeft = 1
	if err := b.publishRetainedVectors(t.Context(), reader, hashes[clusterVectorLookupSize:], vectors); err != nil || calls.Load() != 3 {
		t.Fatalf("remaining batch did not resume: %v, calls %d", err, calls.Load())
	}
	if want := fullReceiptBytes - int64(len("{\"stored\":1}\n")); budget != want {
		t.Fatalf("remaining response bytes: got %d, want %d", budget, want)
	}
}
