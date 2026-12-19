package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/store"
)

func TestParseGHSearchDuration(t *testing.T) {
	tests := []struct {
		value string
		want  time.Duration
	}{
		{value: "", want: 0},
		{value: "60", want: time.Minute},
		{value: "2m", want: 2 * time.Minute},
		{value: "1h30m", want: 90 * time.Minute},
	}
	for _, tt := range tests {
		got, err := parseGHSearchDuration(tt.value)
		if err != nil {
			t.Fatalf("parseGHSearchDuration(%q): %v", tt.value, err)
		}
		if got != tt.want {
			t.Fatalf("parseGHSearchDuration(%q) = %s, want %s", tt.value, got, tt.want)
		}
	}
	if _, err := parseGHSearchDuration("-1s"); err == nil {
		t.Fatal("expected negative duration to fail")
	}
	if _, err := parseGHSearchDuration("nope"); err == nil {
		t.Fatal("expected invalid duration to fail")
	}
}

func TestGHSearchLiteralFlagQuery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.toml")
	dbPath := filepath.Join(dir, "gitcrawl.db")
	seedPortableThread(t, dbPath, 42, "Broken --verbose flag")
	seedPortableThread(t, dbPath, 43, "Unrelated issue")
	app := New()
	var stdout, stderr bytes.Buffer
	app.Stdout, app.Stderr = &stdout, &stderr
	if err := app.Run(ctx, []string{"--config", configPath, "init", "--db", dbPath}); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if err := app.Run(ctx, []string{"--config", configPath, "search", "issues", "-R", "openclaw/openclaw", "--json", "number", "--", "--verbose"}); err != nil {
		t.Fatal(err)
	}
	var rows []struct{ Number int }
	if err := json.Unmarshal(stdout.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Number != 42 {
		t.Fatalf("search returned %s; want only issue #42", stdout.String())
	}

	stdout.Reset()
	if err := app.Run(ctx, []string{"--config", configPath, "search", "issues", "-R", "openclaw/openclaw", "--json", "number, body", "--", "--verbose"}); err != nil {
		t.Fatal(err)
	}
	var withBody []struct {
		Number int
		Body   string
	}
	if err := json.Unmarshal(stdout.Bytes(), &withBody); err != nil {
		t.Fatal(err)
	}
	if len(withBody) != 1 || withBody[0].Number != 42 || withBody[0].Body != "Broken --verbose flag" {
		t.Fatalf("search lost requested body: %s", stdout.String())
	}
}

func TestGHSearchCacheStaleUsesRepoSyncRuns(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.toml")
	dbPath := filepath.Join(dir, "gitcrawl.db")
	app := New()
	if err := app.Run(ctx, []string{"--config", configPath, "init", "--db", dbPath}); err != nil {
		t.Fatalf("init: %v", err)
	}

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	repoID, err := st.UpsertRepository(ctx, store.Repository{
		Owner:     "openclaw",
		Name:      "openclaw",
		FullName:  "openclaw/openclaw",
		RawJSON:   "{}",
		UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatalf("repo: %v", err)
	}
	finishedAt := time.Now().UTC().Add(-1 * time.Hour).Format(time.RFC3339Nano)
	if _, err := st.RecordRun(ctx, store.RunRecord{
		RepoID:     repoID,
		Kind:       "sync",
		Scope:      "numbers:13",
		Status:     "success",
		StartedAt:  time.Now().UTC().Format(time.RFC3339Nano),
		FinishedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatalf("record targeted sync: %v", err)
	}
	if _, err := st.RecordRun(ctx, store.RunRecord{
		RepoID:     repoID,
		Kind:       "sync",
		Scope:      "open",
		Status:     "success",
		StartedAt:  finishedAt,
		FinishedAt: finishedAt,
	}); err != nil {
		t.Fatalf("record broad sync: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	run := New()
	run.configPath = configPath
	stale, lastSync, err := run.ghSearchCacheStale(ctx, "openclaw", "openclaw", "open", 2*time.Hour)
	if err != nil {
		t.Fatalf("freshness check: %v", err)
	}
	if stale || lastSync.IsZero() {
		t.Fatalf("expected cache to be fresh, stale=%v lastSync=%s", stale, lastSync)
	}
	stale, _, err = run.ghSearchCacheStale(ctx, "openclaw", "openclaw", "open", 30*time.Minute)
	if err != nil {
		t.Fatalf("stale freshness check: %v", err)
	}
	if !stale {
		t.Fatal("expected cache to be stale")
	}
}

func TestGHSearchCacheStaleWhenRepoMissing(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.toml")
	dbPath := filepath.Join(dir, "gitcrawl.db")
	app := New()
	if err := app.Run(ctx, []string{"--config", configPath, "init", "--db", dbPath}); err != nil {
		t.Fatalf("init: %v", err)
	}

	run := New()
	run.configPath = configPath
	stale, lastSync, err := run.ghSearchCacheStale(ctx, "openclaw", "missing", "open", time.Minute)
	if err != nil {
		t.Fatalf("freshness check: %v", err)
	}
	if !stale || !lastSync.IsZero() {
		t.Fatalf("expected missing repo to be stale, stale=%v lastSync=%s", stale, lastSync)
	}
}

func TestGHSearchSyncIfStaleHydratesCache(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.toml")
	dbPath := filepath.Join(dir, "gitcrawl.db")
	app := New()
	if err := app.Run(ctx, []string{"--config", configPath, "init", "--db", dbPath}); err != nil {
		t.Fatalf("init: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/openclaw/openclaw":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 101, "full_name": "openclaw/openclaw"})
		case "/repos/openclaw/openclaw/issues":
			if r.URL.Query().Get("state") == "closed" {
				if r.URL.Query().Get("since") == "" {
					t.Error("default closed reconciliation needs a coverage watermark")
				}
				_ = json.NewEncoder(w).Encode([]map[string]any{})
				return
			}
			if got := r.URL.Query().Get("state"); got != "open" {
				t.Errorf("state query = %q", got)
				http.Error(w, "invalid test request", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id":         501,
				"number":     501,
				"state":      "open",
				"title":      "sync stale cache",
				"body":       "hydrate before search",
				"html_url":   "https://github.com/openclaw/openclaw/issues/501",
				"created_at": "2026-04-30T00:00:00Z",
				"updated_at": "2026-04-30T00:00:00Z",
				"labels":     []string{"bug", "cache"},
				"assignees":  []map[string]any{},
				"user":       map[string]any{"login": "alice", "type": "User"},
			}})
		default:
			t.Errorf("unexpected path: %s", r.URL.String())
			http.Error(w, "invalid test request", http.StatusBadRequest)
			return
		}
	}))
	defer server.Close()
	t.Setenv("GITHUB_TOKEN", "test-token")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", server.URL)

	run := New()
	var stdout, stderr bytes.Buffer
	run.Stdout = &stdout
	run.Stderr = &stderr
	if err := run.Run(ctx, []string{"--config", configPath, "search", "issues", "stale", "-R", "openclaw/openclaw", "--sync-if-stale", "1s", "--json", "number,title,labels"}); err != nil {
		t.Fatalf("search with stale sync: %v", err)
	}
	if !strings.Contains(stderr.String(), "syncing before search") {
		t.Fatalf("stderr missing stale sync note: %q", stderr.String())
	}
	if !strings.Contains(stdout.String(), `"number": 501`) || !strings.Contains(stdout.String(), `"cache"`) {
		t.Fatalf("search output = %q", stdout.String())
	}
}

func TestGHSearchSyncIfStaleMigratesFreshPortableRuntime(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	remoteDir := filepath.Join(dir, "remote")
	checkoutDir := filepath.Join(dir, "checkout")
	dbRel := filepath.Join("data", "openclaw__openclaw.sync.db")
	if err := os.MkdirAll(filepath.Join(remoteDir, "data"), 0o755); err != nil {
		t.Fatalf("mkdir remote data: %v", err)
	}
	if err := runGit(ctx, remoteDir, "init", "-b", "main"); err != nil {
		t.Fatalf("git init: %v", err)
	}
	seedPortableThread(t, filepath.Join(remoteDir, dbRel), 1, "portable issue")
	prunePortableTestStore(t, filepath.Join(remoteDir, dbRel))
	if err := runGit(ctx, remoteDir, "add", dbRel, portableDBManifestPath(filepath.Join(remoteDir, dbRel))); err != nil {
		t.Fatalf("git add seed: %v", err)
	}
	if err := runGit(ctx, remoteDir, "-c", "user.email=test@example.com", "-c", "user.name=Test", "commit", "-m", "seed store"); err != nil {
		t.Fatalf("git commit seed: %v", err)
	}
	if _, err := syncPortableStore(ctx, remoteDir, checkoutDir); err != nil {
		t.Fatalf("clone portable store: %v", err)
	}

	configPath := filepath.Join(dir, "config.toml")
	if err := New().Run(ctx, []string{"--config", configPath, "init", "--db", filepath.Join(checkoutDir, dbRel)}); err != nil {
		t.Fatalf("init config: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/openclaw/openclaw":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 101, "full_name": "openclaw/openclaw"})
		case "/repos/openclaw/openclaw/issues":
			_ = json.NewEncoder(w).Encode([]map[string]any{githubIssueJSON(501, "issue", "fresh portable runtime")})
		case "/repos/openclaw/openclaw/issues/1":
			http.Error(w, "unreadable retained issue", http.StatusNotFound)
		default:
			t.Errorf("unexpected path: %s", r.URL.String())
			http.Error(w, "invalid test request", http.StatusBadRequest)
			return
		}
	}))
	defer server.Close()
	t.Setenv("GITHUB_TOKEN", "test-token")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", server.URL)

	run := New()
	var stdout, stderr bytes.Buffer
	run.Stdout = &stdout
	run.Stderr = &stderr
	if err := run.Run(ctx, []string{"--config", configPath, "search", "issues", "portable", "-R", "openclaw/openclaw", "--sync-if-stale", "1s", "--json", "number,title"}); err != nil {
		t.Fatalf("search with fresh portable runtime: %v", err)
	}
	if !strings.Contains(stderr.String(), "no cached sync found") {
		t.Fatalf("stderr missing first-sync note: %q", stderr.String())
	}
	if !strings.Contains(stdout.String(), `"number": 501`) {
		t.Fatalf("search output = %q", stdout.String())
	}
	if !gitWorktreeClean(ctx, checkoutDir) {
		t.Fatal("portable checkout should stay clean after live search")
	}

	verify := New()
	verify.configPath = configPath
	rt, err := verify.openLocalRuntimeReadOnly(ctx)
	if err != nil {
		t.Fatalf("open migrated runtime: %v", err)
	}
	defer rt.Store.Close()
	if rt.SourceDBPath == rt.Config.DBPath {
		t.Fatalf("runtime db path should differ from portable source: %s", rt.Config.DBPath)
	}
	var schemaVersion int
	if err := rt.Store.DB().QueryRowContext(ctx, `pragma user_version`).Scan(&schemaVersion); err != nil {
		t.Fatalf("read runtime schema version: %v", err)
	}
	if schemaVersion != 16 {
		t.Fatalf("runtime schema version = %d, want 16", schemaVersion)
	}
	var tableName string
	if err := rt.Store.DB().QueryRowContext(ctx, `select name from sqlite_schema where type = 'table' and name = 'sync_runs'`).Scan(&tableName); err != nil {
		t.Fatalf("read migrated sync_runs table: %v", err)
	}
}

func TestGHSearchJSONHelpersCoverFieldsAndFallbackLabels(t *testing.T) {
	thread := store.Thread{
		Number:          10,
		Title:           "title",
		State:           "closed",
		HTMLURL:         "https://github.test/10",
		UpdatedAtGitHub: "",
		UpdatedAt:       "2026-04-30T00:00:00Z",
		CreatedAtGitHub: "2026-04-29T00:00:00Z",
		ClosedAtGitHub:  "2026-04-30T01:00:00Z",
		MergedAtGitHub:  "2026-04-30T02:00:00Z",
		LabelsJSON:      `["bug",""," triage "]`,
		AssigneesJSON:   `["alice"," bob ",""]`,
		IsDraft:         true,
		AuthorLogin:     "alice",
		AuthorType:      "User",
		Body:            "body text",
	}
	rows, err := ghSearchJSONRows([]store.Thread{thread}, "number,title,state,url,updatedAt,createdAt,closedAt,mergedAt,labels,assignees,isDraft,author,body")
	if err != nil {
		t.Fatalf("json rows: %v", err)
	}
	want := []map[string]any{{
		"number":    10,
		"title":     "title",
		"state":     "closed",
		"url":       "https://github.test/10",
		"updatedAt": "2026-04-30T00:00:00Z",
		"createdAt": "2026-04-29T00:00:00Z",
		"closedAt":  "2026-04-30T01:00:00Z",
		"mergedAt":  "2026-04-30T02:00:00Z",
		"labels":    []ghLabel{{Name: "bug"}, {Name: "triage"}},
		"assignees": []map[string]any{{"login": "alice"}, {"login": " bob "}},
		"isDraft":   true,
		"author":    map[string]any{"login": "alice", "type": "User"},
		"body":      "body text",
	}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %#v, want %#v", rows, want)
	}
	if labels := ghLabelsFromJSON(`not-json`); labels != nil {
		t.Fatalf("bad labels = %#v", labels)
	}
	if _, err := ghSearchJSONRows([]store.Thread{thread}, "number,missing"); err == nil {
		t.Fatal("unsupported json field should fail")
	}
	if _, err := parseGHSearchLimit("5", "6"); err == nil {
		t.Fatal("disagreeing limits should fail")
	}
	if err := validateGHSearchState("bogus"); err == nil {
		t.Fatal("bad state should fail")
	}
	query, repo, state := parseGHSearchQuery("repo:openclaw/openclaw is:pr is:closed hello world")
	if query != "hello world" || repo != "openclaw/openclaw" || state != "closed" {
		t.Fatalf("query=%q repo=%q state=%q", query, repo, state)
	}
}

func TestGHSearchLiveEmptyCheckDefaultsToOpenIssues(t *testing.T) {
	if !ghSearchNeedsLiveEmptyCheck("issue", "", "") {
		t.Fatal("empty issue search should need live open-list confirmation")
	}
	if !ghSearchNeedsLiveEmptyCheck("issue", "   ", " open ") {
		t.Fatal("explicit open issue search should need live open-list confirmation")
	}
	if ghSearchNeedsLiveEmptyCheck("pull_request", "", "") {
		t.Fatal("pull request searches should not use issue-list fallback")
	}
	if ghSearchNeedsLiveEmptyCheck("issue", "label:bug", "") {
		t.Fatal("query searches should not use broad empty-list fallback")
	}
	if got := ghDefaultListState(" closed "); got != "closed" {
		t.Fatalf("default state = %q", got)
	}
}
