package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openclaw/crawlkit/control"
	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestStatusReportsDanglingSelectedConfig(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	configHome := filepath.Join(dir, "config")
	t.Setenv("XDG_CONFIG_HOME", configHome)
	t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
	t.Setenv("GITCRAWL_CONFIG", "")
	t.Setenv("GITCRAWL_DB_PATH", "")
	t.Setenv("GITCRAWL_NO_UPDATE_CHECK", "1")
	path := filepath.Join(configHome, "gitcrawl", "config.toml")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing.toml"), path); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("creating symlinks is unavailable: %v", err)
		}
		t.Fatal(err)
	}
	legacy := filepath.Join(dir, ".config", "gitcrawl", "config.toml")
	legacyDB := filepath.Join(dir, "legacy.db")
	if err := os.MkdirAll(filepath.Dir(legacy), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacy, []byte("db_path = "+strconv.Quote(legacyDB)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("implicit config keeps the existing archive", func(t *testing.T) {
		app := New()
		var stdout bytes.Buffer
		app.Stdout = &stdout
		if err := app.Run(context.Background(), []string{"status", "--json"}); err != nil {
			t.Fatal(err)
		}
		var status control.Status
		if err := json.Unmarshal(stdout.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		if status.ConfigPath != legacy || status.DatabasePath != legacyDB {
			t.Fatalf("status paths = %q, %q", status.ConfigPath, status.DatabasePath)
		}
	})
	t.Run("explicit config stays selected", func(t *testing.T) {
		app := New()
		var stdout bytes.Buffer
		app.Stdout = &stdout
		err := app.Run(context.Background(), []string{"--config", path, "status", "--json"})
		if err == nil || !strings.Contains(err.Error(), "dangling symlink") || !strings.Contains(err.Error(), path) {
			t.Fatalf("status error = %v, output = %q", err, stdout.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("status emitted a default archive: %s", stdout.String())
		}
	})
}

func TestCloudStatusSeparatesPublicationFromIngest(t *testing.T) {
	const syncedAt = "2026-11-30T13:45:46Z"
	const published = "pg-gitcrawl-current-v1:fixture:119577"
	const warning = "Source coverage and acquisition freshness remain unverified."
	receiptTimes := [...]string{"2026-12-01T21:10:00Z", "2026-12-01T21:15:00Z", "2026-12-01T21:20:00Z"}
	t.Setenv("GITCRAWL_NO_UPDATE_CHECK", "1")
	t.Setenv("CRAWL_REMOTE_TOKEN", "fixture-reader")
	for _, tc := range []struct {
		name, schema, snapshot, sync string
		legacyFallback               bool
	}{
		{"PostgreSQL receipt only", "postgres-gitcrawl-current", published, "", false},
		{"PostgreSQL with reported sync", "postgres-gitcrawl-current", published, syncedAt, false},
		{"legacy receipt fallback", "sqlite", "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/v1/apps/gitcrawl/archives/fixture/status" ||
					r.Header.Get("Authorization") != "Bearer fixture-reader" {
					t.Error("unexpected archive status request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				i := int(reads.Add(1)) - 1
				if i >= len(receiptTimes) {
					t.Error("unexpected extra archive status request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				json.NewEncoder(w).Encode(remote.Status{
					App: "gitcrawl", Archive: "fixture", Mode: "cloud", SchemaName: tc.schema,
					ActiveSnapshotID: tc.snapshot, LastSyncAt: tc.sync, LastIngestAt: receiptTimes[i],
					Warnings: []string{warning},
				})
			}))
			defer server.Close()
			dir := t.TempDir()
			cfg := config.Default()
			cfg.DBPath = filepath.Join(dir, "must-not-create.db")
			cfg.Remote.Endpoint, cfg.Remote.Archive, cfg.Remote.Mode = server.URL, "fixture", remote.ModeCloud
			cfgPath := filepath.Join(dir, "reader.toml")
			if err := config.Save(cfgPath, cfg); err != nil {
				t.Fatal(err)
			}
			for i, command := range [][]string{{"status", "--json"}, {"remote", "status", "--json"}} {
				app := New()
				var out bytes.Buffer
				app.Stdout, app.Stderr = &out, &bytes.Buffer{}
				if err := app.Run(t.Context(), append([]string{"--config", cfgPath}, command...)); err != nil {
					t.Fatal(err)
				}
				var got struct {
					control.Status
					ActiveSnapshotID string `json:"active_snapshot_id"`
				}
				if err := json.Unmarshal(out.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				wantSync := tc.sync
				if tc.legacyFallback {
					wantSync = receiptTimes[i]
				}
				if got.ActiveSnapshotID != tc.snapshot || got.LastSyncAt != wantSync ||
					got.Remote == nil || got.Remote.LastIngestAt != receiptTimes[i] || got.Remote.LastSyncAt != tc.sync ||
					len(got.Databases) != 1 || got.Databases[0].Kind != tc.schema || len(got.Warnings) != 1 {
					t.Fatalf("%v lost publication diagnostics: %s", command, out.String())
				}
			}
			app := New()
			var out bytes.Buffer
			app.Stdout, app.Stderr = &out, &bytes.Buffer{}
			if err := app.Run(t.Context(), []string{"--config", cfgPath, "doctor", "--json"}); err != nil {
				t.Fatal(err)
			}
			var doctor struct {
				Remote struct {
					Health           string   `json:"health"`
					ActiveSnapshotID *string  `json:"active_snapshot_id"`
					LastIngestAt     string   `json:"last_ingest_at"`
					LastSyncAt       string   `json:"last_sync_at"`
					Warnings         []string `json:"warnings"`
				} `json:"remote"`
			}
			if err := json.Unmarshal(out.Bytes(), &doctor); err != nil {
				t.Fatal(err)
			}
			got := doctor.Remote
			if got.Health != "ok" || got.LastSyncAt != tc.sync || got.LastIngestAt != receiptTimes[2] || len(got.Warnings) != 1 || got.Warnings[0] != warning {
				t.Fatalf("doctor lost archive diagnostics: %s", out.String())
			}
			if tc.snapshot == "" && got.ActiveSnapshotID != nil ||
				tc.snapshot != "" && (got.ActiveSnapshotID == nil || *got.ActiveSnapshotID != tc.snapshot) {
				t.Fatalf("doctor reported the wrong publication: %s", out.String())
			}
			if _, err := os.Stat(cfg.DBPath); !os.IsNotExist(err) {
				t.Fatal("cloud diagnostics created a local SQLite database", err)
			}
		})
	}
}

func TestPortableStatusSeparatesExportFromSync(t *testing.T) {
	for _, compression := range []string{"", "gzip"} {
		t.Run(compression, func(t *testing.T) {
			t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
			t.Setenv("GIT_CONFIG_SYSTEM", os.DevNull)
			t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
			ctx := context.Background()
			dir := t.TempDir()
			sourceConfig := filepath.Join(dir, "source.toml")
			source := filepath.Join(dir, "source.db")
			app := New()
			app.Stdout, app.Stderr = &bytes.Buffer{}, &bytes.Buffer{}
			if err := app.Run(ctx, []string{"--config", sourceConfig, "init", "--db", source}); err != nil {
				t.Fatal(err)
			}
			seedPortableThread(t, source, 1, "recent thread")
			st, err := store.Open(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.DB().ExecContext(ctx, `insert into repo_sync_state(repo_id, last_open_close_reconciled_at, updated_at)
				values(1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
				t.Fatal(err)
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			fixture := portableRefreshFixture{
				remote: filepath.Join(dir, "publisher"), checkout: filepath.Join(dir, "subscriber"),
				configPath: filepath.Join(dir, "reader.toml"), relative: "data/archive.db",
			}
			args := []string{"--config", sourceConfig, "portable", "export", "--profile", "current-state-v1",
				"--output-dir", filepath.Join(fixture.remote, "data"), "--database-name", "archive.db",
				"--public-path", fixture.relative, "--json"}
			if compression != "" {
				args = append(args, "--compression", compression)
			}
			if err := app.Run(ctx, args); err != nil {
				t.Fatal(err)
			}
			portableTestGit(t, fixture.remote, "init", "-b", "main")
			portableTestCommit(t, fixture.remote)
			fixture.init(t)
			manifest, exists, err := readPortableDBManifest(portableDBManifestPath(filepath.Join(fixture.checkout, fixture.relative)))
			if err != nil || !exists {
				t.Fatalf("manifest: exists=%t err=%v", exists, err)
			}
			exportedAt, err := time.Parse(time.RFC3339Nano, manifest.ExportedAt)
			if err != nil {
				t.Fatal(err)
			}
			for _, materialized := range []bool{false, true} {
				if materialized {
					fixture.command(t, "threads", "openclaw/openclaw", "--json")
				}
				before := portableTestSnapshot(t, dir)
				var status control.Status
				if err := json.Unmarshal(fixture.command(t, "status", "--json"), &status); err != nil {
					t.Fatal(err)
				}
				if status.LastSyncAt != "" || status.LastExportAt != exportedAt.UTC().Format(time.RFC3339) {
					t.Fatalf("materialized=%t: sync=%q export=%q, want no sync and export=%s", materialized, status.LastSyncAt, status.LastExportAt, exportedAt)
				}
				if !bytes.Equal(before, portableTestSnapshot(t, dir)) {
					t.Fatal("status changed archive, config, or runtime files")
				}
			}
			var doctor struct {
				LastSyncAt   string `json:"last_sync_at"`
				LastExportAt string `json:"last_export_at"`
			}
			if err := json.Unmarshal(fixture.command(t, "doctor", "--json"), &doctor); err != nil {
				t.Fatal(err)
			}
			if doctor.LastSyncAt != "" || doctor.LastExportAt != exportedAt.UTC().Format(time.RFC3339Nano) {
				t.Fatalf("doctor timestamps: %+v", doctor)
			}
			fixture.command(t, "close-thread", "openclaw/openclaw", "--number", "1", "--json")
			fixture.advance(t, compression == "gzip")
			nextPath := portableDBManifestPath(filepath.Join(fixture.remote, fixture.relative))
			next, _, err := readPortableDBManifest(nextPath)
			if err != nil {
				t.Fatal(err)
			}
			next.ExportedAt = exportedAt.Add(time.Hour).Format(time.RFC3339Nano)
			encoded, err := json.Marshal(next)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(nextPath, encoded, 0o600); err != nil {
				t.Fatal(err)
			}
			portableTestCommit(t, fixture.remote)
			result, err := fixture.refresh(t)
			if err != nil || result.MirrorResult != "preserved-local" {
				t.Fatalf("refresh local runtime: %+v, %v", result, err)
			}
			var stale control.Status
			if err := json.Unmarshal(fixture.command(t, "status", "--json"), &stale); err != nil {
				t.Fatal(err)
			}
			if stale.State != "stale" || stale.LastExportAt != "" {
				t.Fatalf("stale runtime borrowed checkout freshness: %+v", stale)
			}
		})
	}
}

func TestApplyPortableExportTime(t *testing.T) {
	const exportedAt = "2026-06-01T02:03:04.123456789Z"
	for _, tc := range []struct {
		name       string
		manifest   string
		runtime    bool
		runtimeSHA string
		wantTime   bool
		wantError  bool
	}{
		{name: "missing manifest"},
		{name: "legacy manifest", manifest: `{"sha256":"abc"}`},
		{name: "source", manifest: `{"sha256":"abc","exportedAt":"` + exportedAt + `"}`, wantTime: true},
		{name: "matching runtime", manifest: `{"sha256":"ABC","exportedAt":"` + exportedAt + `"}`, runtime: true, runtimeSHA: "abc", wantTime: true},
		{name: "stale runtime", manifest: `{"sha256":"abc","exportedAt":"` + exportedAt + `"}`, runtime: true, runtimeSHA: "def"},
		{name: "unknown runtime source", manifest: `{"exportedAt":"` + exportedAt + `"}`, runtime: true},
		{name: "zero timestamp", manifest: `{"exportedAt":"0001-01-01T00:00:00Z"}`},
		{name: "invalid timestamp", manifest: `{"exportedAt":"invalid"}`, wantError: true},
		{name: "invalid manifest", manifest: `{`, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := filepath.Join(t.TempDir(), "source.db")
			if tc.manifest != "" {
				if err := os.WriteFile(portableDBManifestPath(source), []byte(tc.manifest), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			runtime := ""
			if tc.runtime {
				runtime = filepath.Join(t.TempDir(), "runtime.db")
				if err := writePortableStoreRefreshState(portableStoreRefreshStatePath(runtime), portableStoreRefreshState{MirrorHealthSourceSHA256: tc.runtimeSHA}); err != nil {
					t.Fatal(err)
				}
			}
			for _, storedTime := range []time.Time{{}, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} {
				status := store.Status{LastExportAt: storedTime}
				err := applyPortableExportTime(&status, source, runtime)
				if (err != nil) != tc.wantError {
					t.Fatalf("error = %v, want error=%t", err, tc.wantError)
				}
				if tc.wantTime {
					if status.LastExportAt.Format(time.RFC3339Nano) != exportedAt {
						t.Fatalf("export time = %s, want %s", status.LastExportAt, exportedAt)
					}
				} else if !status.LastExportAt.Equal(storedTime) {
					t.Fatalf("stored export time changed: got %s, want %s", status.LastExportAt, storedTime)
				}
			}
		})
	}
}
