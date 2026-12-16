package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/openclaw/gitcrawl/internal/acquireapi"
)

func TestAcquireServiceUsesAPIWithoutSQLiteFallback(t *testing.T) {
	t.Run("standard relay", func(t *testing.T) { verifyAcquireService(t, false) })
	t.Run("reserved relay", func(t *testing.T) { verifyAcquireService(t, true) })
}

func verifyAcquireService(t *testing.T, reserve bool) {
	t.Helper()
	unit, err := os.ReadFile("../../operations/gitcrawl-acquire@.service")
	if err != nil {
		t.Fatal(err)
	}
	var command []string
	for _, line := range strings.Split(string(unit), "\n") {
		if strings.HasPrefix(line, "ExecStart=") {
			command = strings.Fields(strings.TrimPrefix(line, "ExecStart="))
		}
	}
	if len(command) < 7 || strings.Join(command[:6], " ") != "/usr/bin/flock --nonblock --conflict-exit-code=75 /var/lib/gitcrawl/%i/acquire.lock /usr/local/bin/gitcrawl --config" {
		t.Fatal("service must use the source lock and explicit Access config")
	}
	for _, arg := range command {
		if arg == "sync" || arg == "delivery" || arg == "--since" || arg == "--numbers-file" || arg == "--parent-selection-file" || strings.Contains(arg, "sqlite") {
			t.Fatalf("recurrence selects a local archive or overrides the API checkpoint: %s", arg)
		}
	}
	for _, boundary := range []string{"EnvironmentFile=/etc/gitcrawl/provider-%i.env", "TimeoutStartSec=4min", "KillMode=control-group", "MemoryMax=512M"} {
		if !strings.Contains(string(unit), boundary+"\n") {
			t.Fatalf("missing service boundary: %s", boundary)
		}
	}
	root := t.TempDir()
	database := filepath.Join(root, "archive", "native.sqlite")
	t.Setenv("GITCRAWL_DB", database)
	t.Setenv("GITCRAWL_PUBLISHER_TOKEN", "fixture-publisher")
	t.Setenv("GITCRAWL_READER_TOKEN", "fixture-reader")
	t.Setenv("OCTOPOOL_TOKEN", "fixture-relay")
	t.Setenv("OCTOPOOL_ACQUISITION_RESERVE", "")
	relayPath := "/v1/github/request"
	if reserve {
		t.Setenv("OCTOPOOL_ACQUISITION_RESERVE", "1")
		relayPath = "/v1/github/acquisition-request"
	}
	var resumeCommit atomic.Bool
	var oldRelay atomic.Bool
	var providerRequests atomic.Int32
	const headOID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !resumeCommit.Load() {
			t.Error("failed archive API must not fall back to a provider")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != relayPath ||
			r.Header.Get("Authorization") != "Bearer fixture-relay" ||
			!strings.Contains(string(body), `"path":"/graphql"`) {
			t.Error("active commit turn did not use the expected Octopool GraphQL route")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		providerRequests.Add(1)
		if oldRelay.Load() {
			http.NotFound(w, r)
			return
		}
		var data string
		switch {
		case strings.Contains(string(body), `"cursor":"saved"`) && strings.Contains(string(body), "history("):
			data = fmt.Sprintf(`{"repository":{"id":"repo","nameWithOwner":"example/project","object":{"__typename":"Commit","oid":%q,"history":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}`, headOID)
		default:
			t.Error("commit turn lost the saved cursor or queried an unexpected resource")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `{"status":200,"body":{"data":%s},"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"bypass"},"identity":{"kind":"github_app"}}`, data)
	}))
	defer provider.Close()
	t.Setenv("OCTOPOOL_URL", provider.URL)
	var requests atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		const prefix = "/v1/apps/gitcrawl/archives/fixture/acquisition/"
		if r.Header.Get("Authorization") == "Bearer fixture-publisher" {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == prefix+"state":
				if !resumeCommit.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				fmt.Fprintf(w, `{"revision":1,"sequence":20,"completedThrough":"2026-01-04T00:00:00Z","checkpoint":{"schema":"github-commits-checkpoint/v1","nextCursor":"saved","complete":false},"activeRun":{"id":"gitcrawl-commits-fixture","mode":"commits","expectedRevision":0,"horizon":"2026-01-04T00:00:00Z","scope":{"schema":"github-commits-scope/v1","repository":"example/project","repositoryNodeId":"repo","branch":"main","headOid":%q,"since":"2026-01-03T23:00:00Z","parentCheckpoint":{"version":1}}}}`, headOID)
				return
			case resumeCommit.Load() && r.Method == http.MethodPost && r.URL.Path == prefix+"pages":
				body, err := io.ReadAll(r.Body)
				var page acquireapi.PageRequest
				if err == nil && json.Unmarshal(body, &page) == nil && page.RunID == "gitcrawl-commits-fixture" &&
					page.ExpectedRevision == 1 && page.Final && page.Commits != nil && page.Commits.Cursor == "saved" {
					_ = json.NewEncoder(w).Encode(acquireapi.Receipt{RunID: page.RunID, PageID: page.ID, Revision: 2, Final: true, SHA256: fmt.Sprintf("%x", sha256.Sum256(body))})
					return
				}
			}
		}
		t.Error("service lost its API source, publisher identity, or saved commit checkpoint")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer api.Close()
	configPath := filepath.Join(root, "access.toml")
	if err := os.WriteFile(configPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{"GITCRAWL_ORIGIN": api.URL, "GITCRAWL_ARCHIVE": "fixture", "GITCRAWL_REPOSITORY": "example/project"}
	args := append([]string(nil), command[5:]...)
	for i, arg := range args {
		args[i] = os.Expand(arg, func(key string) string { return vars[key] })
		if args[i] == "/etc/gitcrawl/acquire-%i.toml" {
			args[i] = configPath
		}
	}
	app := New()
	app.Stdout, app.Stderr = io.Discard, io.Discard
	app.githubAuthTokenLookup = func(context.Context) (string, error) {
		t.Fatal("service resolved a personal GitHub credential")
		return "", nil
	}
	err = app.Run(context.Background(), args)
	if err == nil || !strings.Contains(err.Error(), "acquisition state failed (HTTP 503)") || requests.Load() != 1 {
		t.Fatalf("service did not stop on its API failure: requests=%d err=%v", requests.Load(), err)
	}
	resumeCommit.Store(true)
	var output bytes.Buffer
	app.Stdout = &output
	if reserve {
		var diagnostics bytes.Buffer
		app.Stderr = &diagnostics
		oldRelay.Store(true)
		err = app.Run(context.Background(), args)
		if err == nil || !strings.Contains(diagnostics.String(), `"code":"acquisition_route_unavailable"`) ||
			requests.Load() != 2 || providerRequests.Load() != 1 {
			t.Fatalf("unavailable guarded relay changed the saved run: archive=%d relay=%d err=%v", requests.Load(), providerRequests.Load(), err)
		}
		oldRelay.Store(false)
		output.Reset()
	}
	beforeArchive, beforeRelay := requests.Load(), providerRequests.Load()
	err = app.Run(context.Background(), args)
	var result acquireapi.CycleResult
	if err != nil || requests.Load() != beforeArchive+2 || providerRequests.Load() != beforeRelay+1 || json.Unmarshal(output.Bytes(), &result) != nil ||
		result.Mode != "commits" || !result.Resumed || result.RunID != "gitcrawl-commits-fixture" || result.Revision != 2 || !result.Complete {
		t.Fatalf("service did not complete the saved commit run in the existing journal format: archive=%d relay=%d output=%s err=%v", requests.Load(), providerRequests.Load(), output.String(), err)
	}
	if _, err := os.Stat(filepath.Dir(database)); !os.IsNotExist(err) {
		t.Fatalf("service entered SQLite runtime: %v", err)
	}
}

func TestAcquireAPIRejectsInvalidOctopoolReserveMode(t *testing.T) {
	t.Setenv("OCTOPOOL_TOKEN", "")
	t.Setenv("OCTOPOOL_URL", "")
	t.Setenv("OCTOPOOL_POOL", "")
	base := []string{"acquire-api", "--endpoint", "http://127.0.0.1:1", "--source", "fixture", "--repo", "example/project",
		"--publisher-token-env", "FIXTURE_PUBLISHER", "--reader-token-env", "FIXTURE_READER"}
	for _, test := range []struct {
		value, want string
		flags       []string
	}{
		{"false", "must be unset or 1", nil},
		{"1", "cannot be combined with Octopool configuration", []string{"--github-app-token-stdin"}},
		{"1", "does not support bulk parent selection", []string{"--parent-selection-file", "not-read"}},
	} {
		t.Setenv("OCTOPOOL_ACQUISITION_RESERVE", test.value)
		app := New()
		app.Stdout, app.Stderr = io.Discard, io.Discard
		if err := app.Run(context.Background(), append(append([]string(nil), base...), test.flags...)); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Fatalf("expected %q, got %v", test.want, err)
		}
	}
}

func TestAcquireServicePartialResumeStopsAtGuardedQuota(t *testing.T) {
	const runID = "gitcrawl-commits-fixture"
	const headOID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const horizon = "2026-01-04T00:00:00Z"
	t.Setenv("OCTOPOOL_TOKEN", "fixture-relay")
	t.Setenv("OCTOPOOL_ACQUISITION_RESERVE", "1")
	t.Setenv("FIXTURE_PUBLISHER", "fixture-publisher")
	t.Setenv("FIXTURE_READER", "fixture-reader")
	var relayReads atomic.Int32
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/github/acquisition-request" ||
			r.Header.Get("Authorization") != "Bearer fixture-relay" || !bytes.Contains(body, []byte("history(")) {
			t.Error("cycle used a provider path outside guarded history")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch relayReads.Add(1) {
		case 1:
			if !bytes.Contains(body, []byte(`"cursor":"saved"`)) {
				t.Error("first turn did not read the saved cursor")
			}
			fmt.Fprintf(w, `{"status":200,"body":{"data":{"repository":{"id":"repo","nameWithOwner":"example/project","object":{"__typename":"Commit","oid":%q,"history":{"nodes":[{"id":"commit","oid":%q,"committedDate":%q,"repository":{"id":"repo","nameWithOwner":"example/project"}}],"pageInfo":{"hasNextPage":true,"endCursor":"next"}}}}}},"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"bypass"},"identity":{"kind":"github_app"}}`, headOID, headOID, horizon)
		case 2:
			if !bytes.Contains(body, []byte(`"cursor":"next"`)) {
				t.Error("second turn did not use the newly saved cursor")
			}
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, `{"error":{"code":"acquisition_quota_reserve","details":{"resource":"graphql","reset_at":2000000000}}}`)
		default:
			t.Error("cycle retried after quota refusal")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer relay.Close()
	t.Setenv("OCTOPOOL_URL", relay.URL)

	var stateReads, pageWrites atomic.Int32
	const prefix = "/v1/apps/gitcrawl/archives/fixture/acquisition/"
	archive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-publisher" {
			t.Error("cycle used a wrong archive credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == prefix+"state":
			stateReads.Add(1)
			revision, cursor := int32(1), "saved"
			if pageWrites.Load() == 1 {
				revision, cursor = 2, "next"
			}
			fmt.Fprintf(w, `{"revision":%d,"sequence":%d,"completedThrough":%q,"checkpoint":{"schema":"github-commits-checkpoint/v1","nextCursor":%q,"complete":false},"activeRun":{"id":%q,"mode":"commits","expectedRevision":0,"horizon":%q,"scope":{"schema":"github-commits-scope/v1","repository":"example/project","repositoryNodeId":"repo","branch":"main","headOid":%q,"since":"2026-01-03T23:00:00Z","parentCheckpoint":{"version":1}}}}`, revision, 19+revision, horizon, cursor, runID, horizon, headOID)
		case r.Method == http.MethodPost && r.URL.Path == prefix+"pages":
			body, err := io.ReadAll(r.Body)
			var page acquireapi.PageRequest
			if err != nil || json.Unmarshal(body, &page) != nil || page.RunID != runID ||
				page.ExpectedRevision != 1 || page.Final || page.Commits == nil ||
				page.Commits.Cursor != "saved" || page.Commits.NextCursor != "next" || pageWrites.Add(1) != 1 {
				t.Error("cycle did not persist exactly one partial page")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(acquireapi.Receipt{RunID: page.RunID, PageID: page.ID, Revision: 2, SHA256: fmt.Sprintf("%x", sha256.Sum256(body))})
		default:
			t.Error("cycle attempted to start or advance another run")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer archive.Close()

	var output, diagnostics bytes.Buffer
	a := New()
	a.Stdout, a.Stderr = &output, &diagnostics
	err := a.Run(context.Background(), []string{"acquire-api", "--endpoint", archive.URL, "--source", "fixture", "--repo", "example/project",
		"--publisher-token-env", "FIXTURE_PUBLISHER", "--reader-token-env", "FIXTURE_READER", "--json",
		"--cycle", "--cycle-turns", "4", "--cycle-one-window", "--cycle-resume-partial", "--commit-max-pages", "1"})
	var result struct {
		Turns []acquireapi.CycleResult `json:"turns"`
	}
	if err == nil || !strings.Contains(diagnostics.String(), `"code":"acquisition_quota_reserve"`) ||
		relayReads.Load() != 2 || stateReads.Load() != 2 || pageWrites.Load() != 1 ||
		json.Unmarshal(output.Bytes(), &result) != nil || len(result.Turns) != 2 {
		t.Fatalf("cycle did not checkpoint once and stop on quota: stdout=%s stderr=%s err=%v", output.String(), diagnostics.String(), err)
	}
	for _, turn := range result.Turns {
		if turn.Mode != "commits" || !turn.Resumed || turn.RunID != runID || turn.Revision != 2 || turn.Complete {
			t.Fatalf("cycle lost the partial run: %+v", result.Turns)
		}
	}
}

func TestAcquireAPIRejectsOctopoolCredentialReuse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("credential reuse must be rejected before either endpoint is contacted")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	t.Setenv("OCTOPOOL_URL", server.URL)
	t.Setenv("OCTOPOOL_ACQUISITION_RESERVE", "")
	t.Setenv("FIXTURE_PUBLISHER", "fixture-publisher")
	t.Setenv("FIXTURE_READER", "fixture-reader")
	args := []string{"acquire-api", "--cycle", "--endpoint", server.URL, "--source", "fixture",
		"--repo", "example/project", "--publisher-token-env", "FIXTURE_PUBLISHER", "--reader-token-env", "FIXTURE_READER"}
	for _, duplicate := range []string{"fixture-publisher", "fixture-reader", "fixture-publisher ", "fixture-reader\t", "fixture-reader\xa0"} {
		t.Setenv("OCTOPOOL_TOKEN", duplicate)
		app := New()
		app.Stdout, app.Stderr = io.Discard, io.Discard
		if err := app.Run(context.Background(), args); err == nil || !strings.Contains(err.Error(), "Octopool caller credential must differ") {
			t.Fatalf("expected credential separation refusal, got %v", err)
		}
	}
}
