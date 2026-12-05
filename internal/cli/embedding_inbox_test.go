//go:build darwin || linux

package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/store"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type inboxTestTransport func(*http.Request) (*http.Response, error)

func (f inboxTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNativeInboxExplicitCommand(t *testing.T) {
	ctx := t.Context()
	if _, portable, e := portableStoreRoot(ctx, filepath.Join(os.TempDir(), "archive.db")); e != nil {
		t.Fatal(e)
	} else if portable {
		t.Setenv("TMPDIR", "")
	}
	d := t.TempDir()
	path := filepath.Join(d, "archive.db")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	must(os.WriteFile(filepath.Join(d, "runner.lock"), nil, 0600))
	s, e := store.Open(ctx, path)
	must(e)
	defer s.Close()
	_, e = s.EnableRecordEfficiency(ctx, "2026-01-01T00:00:00Z")
	must(e)
	_, e = s.EnableChangeContract(ctx, store.ChangeContractEnableOptions{Version: 2})
	must(e)
	cfg := config.Default()
	cfg.DBPath = path
	cfg.CacheDir = filepath.Join(d, "cache")
	cfg.VectorDir = filepath.Join(d, "vectors")
	cfg.LogDir = filepath.Join(d, "logs")
	cfg.OpenAI.EmbedDimensions = 3072
	cfg.OpenAI.EmbedModel = "text-embedding-3-large"
	cfg.OpenAI.EmbedBaseURL = "https://clawrouter.openclaw.ai/v1/native/openai/v1"
	cfgPath := filepath.Join(d, "config.toml")
	must(config.Save(cfgPath, cfg))
	t.Setenv("GITCRAWL_DB_PATH", path)
	t.Setenv("OPENAI_API_KEY", "clawrouter-live-fixture-test-key")
	t.Setenv("GITCRAWL_EMBED_BASE_URL", cfg.OpenAI.EmbedBaseURL)
	t.Setenv("GITCRAWL_NO_UPDATE_CHECK", "1")
	repo := store.Repository{Owner: "fixture", Name: "two", FullName: "fixture/two", GitHubRepoID: "22", RawJSON: `{"id":22,"node_id":"repo22","full_name":"fixture/two","private":false,"visibility":"public","owner":{"id":7,"login":"fixture","type":"Organization"}}`}
	rid, e := s.UpsertRepository(ctx, repo)
	must(e)
	id, e := s.UpsertThread(ctx, store.Thread{RepoID: rid, GitHubID: "17", Number: 17, Kind: "issue", State: "open", Title: "fixture", RawJSON: "{}", LabelsJSON: "[]", AssigneesJSON: "[]"})
	must(e)
	put := func(text string) {
		_, e = s.UpsertDocument(ctx, store.Document{ThreadID: id, Title: "fixture", RawText: text, DedupeText: text})
		must(e)
	}
	put("first exact input")
	identity, e := orgArchiveIdentity(path)
	must(e)
	f, e := openOrgReleaseFence(ctx, path, nil)
	must(e)
	pin, _ := json.Marshal(orgAuthorityPin{orgFencePin: f.Pin(), ArchiveIdentity: identity})
	must(f.Close())
	must(s.SetAnalyticsState(ctx, orgDispatchPinKey, string(pin)))
	bindings := `[{"github_repo_id":"22","node_id":"repo22","full_name":"fixture/two","visibility":"public","membership":"public_org"}]`
	must(s.SetAnalyticsState(ctx, "org_watch_bindings_v1:fixture", bindings))
	now := time.Now().UTC()
	g := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_id":"7","org_login":"fixture","generation":"1","observed_at":%q,"expires_at":%q,"repositories":%s}`, now.Format(time.RFC3339Nano), now.Add(3*time.Minute).Format(time.RFC3339Nano), bindings)
	must(s.SetAnalyticsState(ctx, "org_watch_public_v1:fixture", g))
	p := inboxApproval{Format: "gitcrawl.native-embedding-approval.v1", Archive: path, ArchiveIdentity: identity, Endpoint: cfg.OpenAI.EmbedBaseURL, ExpiresAt: now.Add(time.Hour).Format(time.RFC3339Nano), Egress: true, Policy: store.InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "repo22", Repository: "fixture/two", Basis: cfg.EmbeddingBasis, Model: cfg.OpenAI.EmbedModel, Dimensions: 3072}}
	must(s.DB().QueryRow(`select epoch,generation from change_contract_state where id=1`).Scan(&p.JournalEpoch, &p.JournalGeneration))
	b, _ := json.Marshal(p)
	policy := filepath.Join(d, "policy.json")
	must(os.WriteFile(policy, b, 0600))
	digest := fmt.Sprintf("%x", sha256.Sum256(b))
	run := func(action string) (int, error) {
		app := New()
		var out bytes.Buffer
		app.Stdout = &out
		app.Stderr = io.Discard
		e := app.Run(ctx, []string{"--config", cfgPath, "--json", "embedding-inbox", action, "--policy", policy, "--sha256", digest, "--limit", "8"})
		if e != nil {
			return 0, e
		}
		var r struct{ Embedded int }
		e = json.Unmarshal(out.Bytes(), &r)
		return r.Embedded, e
	}
	var sent []string
	old := http.DefaultTransport
	defer func() { http.DefaultTransport = old }()
	http.DefaultTransport = inboxTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != "https://clawrouter.openclaw.ai/v1/native/openai/v1/embeddings" {
			return nil, errors.New("unqualified request")
		}
		var req struct {
			Input      []string
			Model      string
			Dimensions int
		}
		if e := json.NewDecoder(r.Body).Decode(&req); e != nil || len(req.Input) != 1 || req.Model != "text-embedding-3-large" || req.Dimensions != 3072 {
			return nil, errors.New("wrong request shape")
		}
		sent = append(sent, req.Input[0])
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"model":"text-embedding-3-large","data":[{"index":0,"embedding":[1,` + strings.Repeat("0,", 3070) + `0]}]}`))}, nil
	})
	for _, action := range []string{"enroll", "step", "step"} {
		_, e = run(action)
		must(e)
	}
	put("second exact input")
	n, e := run("step")
	must(e)
	if n != 1 || strings.Join(sent, ",") != "first exact input,second exact input" {
		t.Fatal(n, sent)
	}
	copyPath := filepath.Join(t.TempDir(), "cloud.db")
	_, e = s.DB().Exec(`vacuum into ?`, copyPath)
	must(e)
	copyDB, e := store.OpenWritableWithoutMigration(ctx, copyPath)
	must(e)
	must(sanitizeCloudSQLiteSnapshot(ctx, copyDB.DB()))
	var leak int
	must(copyDB.DB().QueryRow(`select count(*) from sqlite_schema where name glob 'change_contract_native_embed_inbox_v1_*' or name='analytics_collection_state'`).Scan(&leak))
	must(copyDB.Close())
	if leak != 0 {
		t.Fatal("cloud copy retained inbox custody")
	}
	put("serialized transport barrier")
	runner, e := os.OpenFile(filepath.Join(d, "runner.lock"), os.O_RDWR, 0600)
	must(e)
	must(lockPortableFile(runner))
	if _, e = run("step"); e == nil || len(sent) != 2 {
		t.Fatal("purge first did not fence dispatch", e)
	}
	must(runner.Close())
	priorTransport := http.DefaultTransport
	entered, release := make(chan struct{}), make(chan struct{})
	http.DefaultTransport = inboxTestTransport(func(r *http.Request) (*http.Response, error) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		return priorTransport.RoundTrip(r)
	})
	done := make(chan error, 1)
	go func() { _, e := run("step"); done <- e }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no dispatch barrier")
	}
	if _, parkErr := run("park"); parkErr == nil {
		t.Fatal("withdrawal completed ahead of in-flight dispatch")
	}
	purge := New()
	purge.Stdout = io.Discard
	purge.Stderr = io.Discard
	purgeErr := purge.Run(ctx, []string{"--config", cfgPath, "--json", "purge-threads", "fixture/two", "--numbers", "17", "--apply", strings.Repeat("0", 64)})
	if purgeErr == nil || !strings.Contains(purgeErr.Error(), "lock busy") {
		t.Fatal("purge not fenced", purgeErr)
	}
	close(release)
	must(<-done)
	http.DefaultTransport = priorTransport
	if len(sent) != 3 {
		t.Fatal("expected one protected dispatch")
	}
	put("withheld third input")
	must(s.SetAnalyticsState(ctx, "org_watch_public_v1:fixture", "{}"))
	if _, e = run("step"); e == nil || len(sent) != 3 {
		t.Fatal("withdrawal dispatched", e, sent)
	}
	_, e = run("park")
	must(e)
	must(s.SetAnalyticsState(ctx, "org_watch_public_v1:fixture", g))
	if _, err := run("step"); err == nil || len(sent) != 3 {
		t.Fatal("completed approval withdrawal did not prevent dispatch", err)
	}
	var count int
	must(s.DB().QueryRow(`select count(*) from thread_vectors where thread_id=?`, id).Scan(&count))
	if count != 1 {
		t.Fatal("rollback lost vector")
	}
}
