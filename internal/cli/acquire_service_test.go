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
	var resumeCommit atomic.Bool
	var providerRequests atomic.Int32
	const headOID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !resumeCommit.Load() {
			t.Error("failed archive API must not fall back to a provider")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/github/request" ||
			r.Header.Get("Authorization") != "Bearer fixture-relay" ||
			!strings.Contains(string(body), `"path":"/graphql"`) {
			t.Error("active commit turn did not use the expected Octopool GraphQL route")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		providerRequests.Add(1)
		var data string
		switch {
		case strings.Contains(string(body), "defaultBranchRef"):
			data = fmt.Sprintf(`{"repository":{"id":"repo","nameWithOwner":"example/project","defaultBranchRef":{"name":"main","target":{"oid":%q}}}}`, headOID)
		case strings.Contains(string(body), `"cursor":"saved"`) && strings.Contains(string(body), "history("):
			data = fmt.Sprintf(`{"repository":{"id":"repo","nameWithOwner":"example/project","object":{"__typename":"Commit","oid":%q,"history":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}`, headOID)
		default:
			t.Error("commit turn lost the saved cursor or queried an unexpected resource")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `{"status":200,"body":{"data":%s},"body_encoding":"json","relay":{"route_kind":"graphql_read"},"identity":{"kind":"github_app"}}`, data)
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
	err = app.Run(context.Background(), args)
	var result acquireapi.CycleResult
	if err != nil || requests.Load() != 3 || providerRequests.Load() != 2 || json.Unmarshal(output.Bytes(), &result) != nil ||
		result.Mode != "commits" || !result.Resumed || result.RunID != "gitcrawl-commits-fixture" || result.Revision != 2 || !result.Complete {
		t.Fatalf("service did not complete the saved commit run in the existing journal format: archive=%d relay=%d output=%s err=%v", requests.Load(), providerRequests.Load(), output.String(), err)
	}
	if _, err := os.Stat(filepath.Dir(database)); !os.IsNotExist(err) {
		t.Fatalf("service entered SQLite runtime: %v", err)
	}
}

func TestAcquireAPIRejectsOctopoolCredentialReuse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("credential reuse must be rejected before either endpoint is contacted")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	t.Setenv("OCTOPOOL_URL", server.URL)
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
