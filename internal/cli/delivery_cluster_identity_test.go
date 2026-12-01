package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/remotedelivery"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestReconcileClusterDraftRejectsDuplicateUnmatchedIdentity(t *testing.T) {
	retained := store.RetainedClusterIdentities{Threads: []store.ClusterThreadIdentity{
		{ID: 7, Number: 42, GitHubID: "5000", Kind: "issue"},
		{ID: 8, Number: 42, GitHubID: "5000", Kind: "issue"},
	}}
	_, err := reconcileDraftIdentities(1, &clusterGraphCandidate{}, nil, retained)
	if err == nil || !strings.Contains(err.Error(), "ambiguous GitHub thread identities") {
		t.Fatal("ambiguous retained identity was assigned distinct reservations", err)
	}
}

func TestReconcileClusterDraftDelivery(t *testing.T) {
	const pin = "pg-gitcrawl-current-v1:fixture:11"
	const repository, repoGitHubID = "fixture/repo", "9223372036854775808"
	ctx := t.Context()
	t.Setenv("GITCRAWL_NO_UPDATE_CHECK", "1")
	t.Setenv("CRAWL_REMOTE_TOKEN", "fixture-primary")
	t.Setenv("CRAWL_DRAFT_TOKEN", "fixture-draft")
	dir := t.TempDir()
	legacy := filepath.Join(dir, "retained.db")
	st, err := store.Open(ctx, legacy)
	if err != nil {
		t.Fatal(err)
	}
	localRepo, err := st.UpsertRepository(ctx, store.Repository{FullName: repository, GitHubRepoID: repoGitHubID, RawJSON: `{"private":false}`})
	if err != nil {
		t.Fatal(err)
	}
	var oldIDs []int64
	for _, number := range []int{42, 43, 44, 45, 46} {
		id, err := st.UpsertThread(ctx, store.Thread{RepoID: localRepo, GitHubID: strconv.Itoa(number), Number: number, Kind: "issue", State: "open", LabelsJSON: "[]", AssigneesJSON: "[]"})
		if err != nil {
			t.Fatal(err)
		}
		oldIDs = append(oldIDs, id)
	}
	oldGroup := func(ids ...int64) store.DurableClusterInput {
		identity := durableClusterRepresentative(localRepo, ids[0])
		out := store.DurableClusterInput{StableKey: identity.Hash, StableSlug: store.HumanKeyStableSlug(identity), ClusterType: "duplicate_candidate", RepresentativeThreadID: ids[0]}
		for i, id := range ids {
			role := "related"
			if i == 0 {
				role = "canonical"
			}
			out.Members = append(out.Members, store.DurableClusterMemberInput{ThreadID: id, Role: role})
		}
		return out
	}
	if _, err := st.SaveCompleteDurableClusters(ctx, localRepo, []store.DurableClusterInput{oldGroup(oldIDs[0:2]...), oldGroup(oldIDs[2:4]...), oldGroup(oldIDs[4])}); err != nil {
		t.Fatal(err)
	}
	groups, err := st.ClusterIdentityMetadata(ctx, localRepo)
	if err != nil || len(groups) != 3 {
		t.Fatalf("native identities: %+v %v", groups, err)
	}
	if _, err := st.ExcludeClusterMemberLocally(ctx, localRepo, groups[1].ID, 45, "fixture curation"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(legacy)
	if err != nil {
		t.Fatal(err)
	}
	const primaryRepo = 1
	primaryIDs := []int64{21, 22, 23, oldIDs[4]}
	makeGroup := func(ids ...int64) clusterCandidateGroup {
		g := clusterCandidateGroup{Key: durableClusterRepresentative(primaryRepo, ids[0]).Hash, Representative: ids[0], Type: "duplicate_candidate"}
		for i, id := range ids {
			member := clusterCandidateMember{ThreadID: id, Role: "related"}
			if i == 0 {
				member.Role = "canonical"
			}
			g.Members = append(g.Members, member)
		}
		return g
	}
	draft := clusterInputMeasure{Repository: repository, GitHubRepositoryID: repoGitHubID, InputArchive: "fixture", SnapshotID: pin, SourceCoverage: "unverified", Candidate: &clusterGraphCandidate{
		Profile: "gitcrawl-durable-cluster-candidate-v1", CacheSource: "fixture-drafts", ScoredThreads: 4, MissingThreads: 1,
		Groups: []clusterCandidateGroup{makeGroup(primaryIDs[0:2]...), makeGroup(primaryIDs[2]), makeGroup(primaryIDs[3])},
	}}
	encode := func(v any) []byte {
		t.Helper()
		body, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, mode := range []string{"matched", "transport drift", "source drift", "primary drift", "scope drift", "unverified replaced", "missing member", "foreign member", "duplicate draft member", "wrong draft key", "HTTP error", "request bound", "byte bound", "retained bound"} {
		t.Run(mode, func(t *testing.T) {
			capture := draft
			graph := *draft.Candidate
			capture.Candidate = &graph
			graph.Groups = slices.Clone(graph.Groups)
			switch mode {
			case "source drift":
				graph.CacheSource = "foreign-drafts"
			case "primary drift":
				capture.InputArchive = "foreign-primary"
			case "scope drift":
				capture.GitHubRepositoryID = "22"
			case "unverified replaced":
				capture.SourceCoverage = "complete"
			case "duplicate draft member":
				graph.Groups[2] = makeGroup(primaryIDs[0])
			case "wrong draft key":
				graph.Groups[0].Key = strings.Repeat("a", 64)
			}
			body := encode(capture)
			sum := sha256.Sum256(body)
			gen := hex.EncodeToString(sum[:])
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/v1/apps/gitcrawl/archives/fixture-drafts/cluster-candidates/"+gen || r.Header.Get("Authorization") != "Bearer fixture-draft" {
					t.Error("invalid draft read scope")
				}
				if mode == "HTTP error" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.Write(body)
				if mode == "transport drift" {
					w.Write([]byte("\n"))
				}
			}))
			defer server.Close()
			reader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req remote.QueryRequest
				if r.Method != http.MethodPost || r.URL.Path != "/v1/apps/gitcrawl/archives/fixture/query" || r.Header.Get("Authorization") != "Bearer fixture-primary" || json.NewDecoder(r.Body).Decode(&req) != nil || req.SnapshotID != pin {
					t.Error("invalid pinned archive request")
				}
				page := remote.QueryResult{Stats: remote.QueryStats{SchemaVersion: 1, SnapshotID: pin}}
				switch req.Name {
				case "gitcrawl.repositories.current":
					page.Columns = []string{"id", "full_name", "github_repo_id"}
					page.Rows = [][]any{{"1", repository, repoGitHubID}}
				case "gitcrawl.threads.current":
					for i, threadID := range primaryIDs {
						if mode == "missing member" && i == 3 {
							continue
						}
						if mode == "foreign member" && i == 3 {
							threadID = 1000
						}
						row := threadListTestPage(strconv.FormatInt(threadID, 10))
						row.Columns = append(row.Columns, "raw_json")
						row.Rows[0] = append(row.Rows[0], `{"node_id":"fixture-node"}`)
						page.Columns = row.Columns
						for field, value := range map[string]string{"repo_id": "1", "number": strconv.Itoa([]int{42, 43, 44, 99}[i]), "github_id": strconv.Itoa([]int{42, 43, 44, 99}[i]), "state": "open", "kind": "issue", "body": strings.Repeat("𐐷\"\x00", 280), "labels_json": "[]", "updated_at_gh": "2026-11-30T00:00:00Z"} {
							row.Rows[0][slices.Index(row.Columns, field)] = value
						}
						page.Rows = append(page.Rows, row.Rows[0])
					}
				default:
					t.Error("unexpected archive query", req.Name)
				}
				json.NewEncoder(w).Encode(page)
			}))
			defer reader.Close()
			path := filepath.Join(t.TempDir(), "reader.toml")
			cfg := config.Default()
			cfg.DBPath = filepath.Join(dir, "must-not-create.db")
			cfg.Remote.Mode, cfg.Remote.Endpoint, cfg.Remote.Archive = remote.ModeCloud, reader.URL, "fixture"
			if err := config.Save(path, cfg); err != nil {
				t.Fatal(err)
			}
			rows, requests, byteLimit := "100", "10", "100000"
			if mode == "request bound" {
				requests = "1"
			}
			if mode == "byte bound" {
				byteLimit = "12"
			}
			if mode == "retained bound" {
				rows = "8"
			}
			args := []string{"--config", path, "delivery", "reconcile-cluster-draft", "--repo", repository, "--generation", gen,
				"--candidate-endpoint", server.URL, "--candidate-source", "fixture-drafts", "--candidate-token-env", "CRAWL_DRAFT_TOKEN",
				"--identity-db", legacy, "--max-rows", rows, "--max-requests", requests, "--max-bytes", byteLimit, "--timeout", "8s"}
			var stdout, stderr bytes.Buffer
			app := New()
			app.Stdout, app.Stderr = &stdout, &stderr
			err := app.Run(ctx, args)
			if mode != "matched" {
				if err == nil || stdout.Len() != 0 {
					t.Fatalf("unqualified reconciliation produced output: %v %s %s", err, stdout.String(), stderr.String())
				}
				return
			}
			var plan clusterDraftReconciliation
			if err != nil || json.Unmarshal(stdout.Bytes(), &plan) != nil || plan.PublicationReady || plan.GenerationSHA256 != gen || plan.SnapshotID != pin ||
				plan.MatchedThreads != 3 || plan.UnmatchedIdentities != 2 || len(plan.Targets) != 1 || len(plan.Quarantines) != 2 || len(plan.PreservedClusterIDs) != 3 ||
				len(plan.IdentitySHA256) != 64 || len(plan.PlannerSHA256) != 64 || plan.Targets[0].ClusterID != groups[0].ID {
				t.Fatalf("wrong reconciliation %v %s %s", err, stdout.String(), stderr.String())
			}
			args[3] = "prepare-cluster-bootstrap"
			args = append(args, "--plan-sha256", plan.PlannerSHA256, "--binding", "test-binding", "--seed-id", clusterBootstrapSeedPrefix+strings.Repeat("4", 16),
				"--captured-at", "2026-11-30T00:00:00Z", "--max-encoded-bytes", "100000")
			changedIdentity := filepath.Join(t.TempDir(), "changed-identity.db")
			if err := os.WriteFile(changedIdentity, before, 0600); err != nil {
				t.Fatal(err)
			}
			changed, err := store.Open(ctx, changedIdentity)
			if err != nil {
				t.Fatal(err)
			}
			if err := changed.CloseClusterLocally(ctx, localRepo, groups[2].ID, "new fixture curation"); err != nil {
				changed.Close()
				t.Fatal(err)
			}
			if err := changed.Close(); err != nil {
				t.Fatal(err)
			}
			var canonical []byte
			for _, mode := range []string{"prepare", "replay", "different plan", "different retained archive", "unmarked seed", "invalid time", "encoding bound"} {
				trial := slices.Clone(args)
				switch mode {
				case "different plan":
					trial[slices.Index(trial, "--plan-sha256")+1] = strings.Repeat("a", 64)
				case "different retained archive":
					trial[slices.Index(trial, "--identity-db")+1] = changedIdentity
				case "unmarked seed":
					trial[slices.Index(trial, "--seed-id")+1] = strings.Repeat("4", 32)
				case "invalid time":
					trial[slices.Index(trial, "--captured-at")+1] = "yesterday"
				case "encoding bound":
					trial[slices.Index(trial, "--max-encoded-bytes")+1] = "1"
				}
				stdout.Reset()
				app := New()
				app.Stdout, app.Stderr = &stdout, &stderr
				err := app.Run(ctx, trial)
				if mode != "prepare" && mode != "replay" {
					if err == nil || stdout.Len() != 0 {
						t.Fatalf("%s produced an unqualified bundle: %v", mode, err)
					}
					continue
				}
				if err != nil {
					t.Fatal("bootstrap bundle", err)
				}
				if mode == "replay" {
					if !bytes.Equal(canonical, stdout.Bytes()) {
						t.Fatal("exact plan replay changed the bundle")
					}
					continue
				}
				canonical = bytes.Clone(stdout.Bytes())
				bundle, err := remotedelivery.ReadClusterBundle(ctx, &stdout, remotedelivery.ClusterStageLimits{MaxRows: 50, MaxEncodedBytes: 100000})
				if err != nil {
					t.Fatal("invalid bootstrap wire bundle", err)
				}
				shape := map[string]int{}
				for _, encoded := range bundle.Chunks {
					chunk, err := remote.DecodeGitHubSeedChunk(encoded)
					if err != nil {
						t.Fatal(err)
					}
					for _, row := range chunk.Changes {
						shape[row.Table]++
						if row.Table == "groups" && (len(row.Key) != 1 || row.Key[0].Value == nil || *row.Key[0].Value != strconv.FormatInt(groups[0].ID, 10)) {
							t.Fatal("bundle failed to preserve the eligible cluster ID")
						}
						if row.Table == "threads" && (row.Row[7].Value == nil || len([]rune(*row.Row[7].Value)) != 800) {
							t.Fatal("bundle did not retain the bounded Unicode body excerpt")
						}
					}
				}
				if shape["selection"] != 1 || shape["groups"] != 1 || shape["members"] != 2 || shape["threads"] != 2 {
					t.Fatalf("bundle included held groups: %v", shape)
				}
			}
			proveClusterBootstrapSender(t, path, repository, server.URL, gen, canonical)
		})
	}
	after, err := os.ReadFile(legacy)
	if err != nil || !bytes.Equal(after, before) {
		t.Fatal("reconciliation changed retained SQLite bytes", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "must-not-create.db")); !os.IsNotExist(err) {
		t.Fatal("reconciliation opened the default SQLite database", err)
	}
}

func TestBootstrapMatchesDraft(t *testing.T) {
	group := func(ids ...int64) clusterCandidateGroup {
		g := clusterCandidateGroup{Representative: ids[0]}
		for _, id := range ids {
			g.Members = append(g.Members, clusterCandidateMember{ThreadID: id})
		}
		return g
	}
	for _, tc := range []struct {
		name   string
		groups []clusterCandidateGroup
		pin    string
		match  bool
	}{
		{"approved group with held sibling", []clusterCandidateGroup{group(1, 2), group(3, 4)}, "pin", true},
		{"unreviewed member", []clusterCandidateGroup{group(1, 3)}, "pin", false},
		{"ambiguous representative", []clusterCandidateGroup{group(1, 2), group(1, 4)}, "pin", false},
		{"different pin", []clusterCandidateGroup{group(1, 2)}, "different", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			draft := clusterInputMeasure{Repository: "fixture/repo", GitHubRepositoryID: "99", SnapshotID: tc.pin,
				Candidate: &clusterGraphCandidate{CacheSource: "draft", Groups: tc.groups}}
			bundle := remotedelivery.ClusterBootstrapDelivery{Pin: "pin",
				State:  remotedelivery.ClusterState{GitHubRepositoryID: "99", Registration: remotedelivery.SeedRegistration{Repository: "fixture/repo", Archive: "draft"}},
				Groups: []remotedelivery.ClusterBootstrapGroup{{Representative: 1, Members: []int64{2, 1}}}}
			if got := bootstrapMatchesDraft(bundle, draft); got != tc.match {
				t.Errorf("matches draft = %t, want %t", got, tc.match)
			}
		})
	}
}

func proveClusterBootstrapSender(t *testing.T, cfg, repository, draftOrigin, generation string, envelope []byte) {
	t.Helper()
	const archive, binding = "fixture-drafts", "test-binding"
	path := filepath.Join(t.TempDir(), "approved-bootstrap.json")
	if err := os.WriteFile(path, envelope, 0600); err != nil {
		t.Fatal(err)
	}
	bundle, err := remotedelivery.ReadClusterBundle(t.Context(), bytes.NewReader(envelope), remotedelivery.ClusterStageLimits{MaxRows: 100, MaxEncodedBytes: 100000})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := remote.DecodeGitHubSeedManifest(bundle.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	seed := plan.Manifest().SeedID
	parts := append([][]byte{bundle.Manifest}, bundle.Chunks...)
	parts = append(parts, bundle.Complete)
	t.Setenv("CRAWL_BOOTSTRAP_TOKEN", "fixture-publisher")
	for _, scenario := range []struct {
		name, flag, value                    string
		wantReads, wantWrites, wantConfirmed int
	}{
		{name: "valid", wantReads: 1, wantWrites: len(parts), wantConfirmed: len(parts)},
		{name: "wrong hash", flag: "--bundle-sha256", value: strings.Repeat("a", 64)},
		{name: "wrong binding", flag: "--binding", value: "other"},
		{name: "short part bound", flag: "--max-parts", value: "1"},
		{name: "invalid flags", flag: "--bundle", value: "relative.json"},
		{name: "draft read bound", flag: "--max-read-bytes", value: "1"},
		{name: "missing capability", wantReads: 1},
		{name: "reader token", wantReads: 1},
		{name: "uncertain response", wantReads: 1, wantWrites: 2, wantConfirmed: 1},
		{name: "wrong receipt", wantReads: 1, wantWrites: 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var reads, writes int
			publisher := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == "/v1/contract" {
					reads++
					if r.Header.Get("Authorization") != "" {
						t.Error("contract read sent credentials")
					}
					contract := remote.Contract{Service: "crawl-gitcrawl-clusters", ProtocolVersion: remote.ProtocolVersion}
					if scenario.name != "missing capability" {
						contract.Apps = []remote.AppSpec{{App: "gitcrawl", Capabilities: []string{remotedelivery.ClusterBootstrapCapability}}}
					}
					for _, path := range []string{remote.GitHubSeedsRoute, remote.GitHubSeedChunksRoute, remote.GitHubSeedCompleteRoute} {
						contract.Routes = append(contract.Routes, remote.RouteSpec{Method: "POST", Path: path, Auth: remote.AuthPublisher})
					}
					json.NewEncoder(w).Encode(contract)
					return
				}
				i := writes
				writes++
				body, err := io.ReadAll(r.Body)
				if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer fixture-publisher" || i >= len(parts) || err != nil || !bytes.Equal(body, parts[i]) {
					t.Error("unexpected seed request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				suffix := strconv.Itoa(i - 1)
				switch i {
				case 0:
					suffix = "begin"
				case len(parts) - 1:
					suffix = "complete"
				}
				if scenario.name == "uncertain response" && i == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				batch := "seed1:" + seed + ":" + suffix
				sequence := strconv.Itoa(i + 1)
				if scenario.name == "wrong receipt" {
					sequence = "5"
				}
				hash := sha256.Sum256(body)
				json.NewEncoder(w).Encode(remote.SeedReceipt{App: "gitcrawl", Archive: archive, BindingID: binding, BatchID: batch, Cursor: batch, Sequence: sequence, PayloadSHA256: hex.EncodeToString(hash[:])})
			}))
			digest := sha256.Sum256(envelope)
			args := []string{"--config", cfg, "delivery", "deliver-cluster-bootstrap", "--bundle", path, "--bundle-sha256", hex.EncodeToString(digest[:]),
				"--archive", archive, "--repo", repository, "--binding", binding, "--generation", generation, "--candidate-endpoint", draftOrigin,
				"--candidate-token-env", "CRAWL_DRAFT_TOKEN", "--origin", publisher.URL, "--token-env", "CRAWL_BOOTSTRAP_TOKEN",
				"--max-parts", "30", "--max-rows", "100", "--max-encoded-bytes", "100000", "--max-read-bytes", "100000", "--timeout", "8s"}
			if scenario.flag != "" {
				args[slices.Index(args, scenario.flag)+1] = scenario.value
			}
			if scenario.name == "reader token" {
				t.Setenv("CRAWL_BOOTSTRAP_TOKEN", "fixture-draft")
			}
			app := New()
			var stdout, stderr bytes.Buffer
			app.Stdout, app.Stderr = &stdout, &stderr
			err := app.Run(t.Context(), args)
			publisher.Close()
			if (err == nil) != (scenario.name == "valid") || reads != scenario.wantReads || writes != scenario.wantWrites {
				t.Fatalf("reads=%d writes=%d, output=%s, error=%v", reads, writes, stdout.String(), err)
			}
			if scenario.wantConfirmed > 0 {
				var out deliveryOutput
				if err := json.Unmarshal(stdout.Bytes(), &out); err != nil || out.Receipts != scenario.wantConfirmed {
					t.Fatalf("wrong confirmed receipt count, output=%s error=%v", stdout.String(), err)
				}
			}
		})
	}
}
