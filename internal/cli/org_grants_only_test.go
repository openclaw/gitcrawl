//go:build darwin || linux

package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Prevent an INSERT, UPDATE or DELETE in any ordinary source or scheduler
// table. This also exercises newly added tables without a curated name list.
func guardGrantFixture(t *testing.T, s *store.Store) {
	t.Helper()
	rows, err := s.DB().Query(`SELECT name FROM pragma_table_list WHERE schema='main' AND type='table' AND name NOT LIKE 'sqlite_%' AND name<>'analytics_collection_state'`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	for _, name := range names {
		for _, op := range []string{"INSERT", "UPDATE", "DELETE"} {
			q := fmt.Sprintf(`CREATE TRIGGER %q BEFORE %s ON %q BEGIN SELECT RAISE(ABORT,'unexpected grants-only write'); END`, "guard_"+name+op, op, name)
			if _, err = s.DB().Exec(q); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestOrgGrantsOnlySingleArchiveSuccessAndDenial(t *testing.T) {
	// A workspace-local TMPDIR is correctly classified as a portable checkout.
	t.Setenv("TMPDIR", "")
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "source.db")
	s, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	primary := gh.OrgRepository{ID: 10, NodeID: "R10", FullName: "fixture/core"}
	extra := gh.OrgRepository{ID: 11, NodeID: "R11", FullName: "fixture/other"}
	_, err = s.UpsertRepository(ctx, store.Repository{Owner: "fixture", Name: "core", FullName: primary.FullName, GitHubRepoID: "10", RawJSON: `{"id":10,"node_id":"R10","full_name":"fixture/core","private":false}`})
	if err != nil {
		t.Fatal(err)
	}
	guardGrantFixture(t, s)
	app := New()
	var out bytes.Buffer
	app.Stdout = &out
	app.format = FormatJSON
	cfg := config.Config{DBPath: path}
	newWatch := func() *orgWatch { return &orgWatch{org: "fixture", orgID: 123, primary: primary.FullName} }
	err = app.runOrgGrantsOnly(ctx, cfg, newWatch(), func(context.Context, config.Config, *orgWatch) ([]gh.OrgRepository, map[int64]bool, error) {
		return []gh.OrgRepository{primary, extra}, map[int64]bool{10: true}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var receipt map[string]any
	if err = json.Unmarshal(out.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	read := func(name string, dst any) {
		t.Helper()
		b, e := s.AnalyticsState(ctx, name)
		if e != nil {
			t.Fatal(e)
		}
		if e = json.Unmarshal([]byte(b), dst); e != nil {
			t.Fatal(e)
		}
	}
	var p orgFencePin
	read(orgDispatchPinKey, &p)
	var v orgPublicSnapshot
	read("org_watch_public_v1:fixture", &v)
	var bindings []orgBinding
	read("org_watch_bindings_v1:fixture", &bindings)
	identity, err := orgArchiveIdentity(path)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]any{"schema": "gitcrawl.org-public-grants.v1", "org_id": "123", "complete": true, "generation": "1", "observed_at": v.Observed, "expires_at": v.Expires, "acquisition_dispatches": float64(0), "granted_repositories": float64(2), "archive_identity": identity, "dispatch_lock_dev": p.Dev, "dispatch_lock_ino": p.Ino, "dispatch_contract": orgFenceContract} {
		if receipt[k] != want {
			t.Errorf("receipt %s: got %v want %v", k, receipt[k], want)
		}
	}
	if len(v.Repositories) != 2 || v.Repositories[0].Membership != "installation" || v.Repositories[1].Membership != "public_org" || v.Generation != "1" || len(bindings) != 2 {
		t.Fatal("incorrect committed authority", v, bindings)
	}
	at, e1 := time.Parse(time.RFC3339Nano, v.Observed)
	end, e2 := time.Parse(time.RFC3339Nano, v.Expires)
	if e1 != nil || e2 != nil || end.Sub(at) != orgFreshness || !time.Now().Before(end) {
		t.Fatal(v)
	}
	// Re-enter through the real CLI with a failing managed helper. No provider
	// requests are possible and a previous positive must not be refreshed.
	app.configPath = writeDoctorTestConfig(t, dir, path)
	helper := filepath.Join(dir, "helper")
	if err = os.WriteFile(helper, []byte("#!/bin/sh\nprintf ghp_ineligible_fixture"), 0700); err != nil {
		t.Fatal(err)
	}
	app.githubTokenCommand = &helper
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "")
	t.Setenv("GITHUB_BASE_URL", "")
	out.Reset()
	err = app.runAnalytics(ctx, []string{"fixture/core", "--org-id", "123", "--org-grants-only", "--json"})
	if err == nil || !strings.Contains(err.Error(), "installation token") || out.Len() != 0 {
		t.Fatal("failed census produced success", err, out.String())
	}
	read("org_watch_public_v1:fixture", &v)
	if v.Complete || v.Generation != "2" || v.Expires != v.Observed || len(v.Repositories) != 0 {
		t.Fatal("discovery failure renewed public grants", v)
	}
	// Incomplete pagination must never publish a partial positive set even if
	// the census callback returned rows before reporting its failure.
	incomplete := errors.New("incomplete census")
	err = app.runOrgGrantsOnly(ctx, cfg, newWatch(), func(context.Context, config.Config, *orgWatch) ([]gh.OrgRepository, map[int64]bool, error) {
		return []gh.OrgRepository{primary}, map[int64]bool{10: true}, incomplete
	})
	if !errors.Is(err, incomplete) || out.Len() != 0 {
		t.Fatal("partial discovery produced success", err)
	}
	read("org_watch_public_v1:fixture", &v)
	if v.Complete || v.Generation != "3" || v.Expires != v.Observed || len(v.Repositories) != 0 {
		t.Fatal("partial grant escaped", v)
	}
	if sliceCount(t, s, "SELECT COUNT(*) FROM repositories") != 1 || sliceCount(t, s, "SELECT COUNT(*) FROM analytics_collection_state WHERE name NOT IN ('org_watch_public_v1:fixture','org_watch_bindings_v1:fixture','org_watch_dispatch_fence_v1')") != 0 {
		t.Fatal("acquisition or non-grant scheduler state written")
	}
}
func TestOrgGrantsOnlyArgumentsOwnershipAndNoMigration(t *testing.T) {
	t.Setenv("TMPDIR", "")
	a := New()
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.db")
	a.configPath = writeDoctorTestConfig(t, dir, path)
	args := []string{"openclaw/openclaw", "--org-grants-only", "--json"}
	if releaseNotificationAllowed(append([]string{"analytics"}, args...)) {
		t.Fatal("unrelated release read allowed")
	}
	if err := a.runAnalytics(ctx, args); err == nil || !strings.Contains(err.Error(), "requires --github-token-command") {
		t.Fatal(err)
	}
	helper := filepath.Join(dir, "not-called")
	a.githubTokenCommand = &helper
	for _, flag := range []string{"--once", "--watch", "--enrich", "--apply", "--status", "--org-watch", "--org-census"} {
		if e := a.runAnalytics(ctx, append(args, flag)); e == nil || !strings.Contains(e.Error(), "cannot be combined") {
			t.Fatal(flag, e)
		}
	}
	lock, err := os.OpenFile(filepath.Join(dir, "runner.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err = lockPortableFile(lock); err != nil {
		t.Fatal(err)
	}
	if err = a.runAnalytics(ctx, args); err == nil || !strings.Contains(err.Error(), "ownership lock busy") {
		t.Fatal(err)
	}
	lock.Close()
	if err = a.runAnalytics(ctx, args); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing archive not refused", err)
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("archive created", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`PRAGMA user_version=1`); err != nil {
		t.Fatal(err)
	}
	if err = a.runAnalytics(ctx, args); err == nil || !strings.Contains(err.Error(), "schema version") {
		t.Fatal("foreign schema", err)
	}
	var version, n int
	if err = db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != 1 {
		t.Fatal("migrated", version, err)
	}
	if err = db.QueryRow(`SELECT count(*) FROM sqlite_schema`).Scan(&n); err != nil || n != 0 {
		t.Fatal("created schema", n, err)
	}
}
func TestOrgGrantsOnlyArchiveIdentityMatchesReader(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node needed for cross-runtime wire check")
	}
	p := filepath.Join(t.TempDir(), "archive")
	if err = os.WriteFile(p, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	want, err := exec.Command(node, "-e", `const s=require('node:fs').statSync(process.argv[1],{bigint:true});process.stdout.write(require('node:crypto').createHash('sha256').update(JSON.stringify([s.dev,s.ino,s.birthtimeNs].map(String))).digest('hex'))`, p).Output()
	if err != nil {
		t.Fatal(err)
	}
	got, err := orgArchiveIdentity(p)
	if err != nil || got != string(want) {
		t.Fatal("reader archive identity mismatch", got, string(want), err)
	}
}

func TestOrgGrantsOnlyRejectsArchiveWithoutChangingIt(t *testing.T) {
	t.Setenv("TMPDIR", "")
	for _, tc := range []struct {
		name, reason, journalMode string
		schema, primary           bool
	}{
		{"wrong-version", "schema version", "delete", false, false},
		{"missing-primary", "verify existing primary", "delete", true, false},
		{"wal-missing-primary", "verify existing primary", "wal", true, false},
		{"non-wal", "requires existing WAL", "delete", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			path := filepath.Join(dir, "archive.db")
			if tc.schema {
				s, err := store.Open(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				if tc.primary {
					_, err = s.UpsertRepository(ctx, store.Repository{Owner: "fixture", Name: "core", FullName: "fixture/core", GitHubRepoID: "10", RawJSON: `{"node_id":"R10"}`})
					if err != nil {
						t.Fatal(err)
					}
				}
				if err = s.Close(); err != nil {
					t.Fatal(err)
				}
			}
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec("PRAGMA journal_mode=" + tc.journalMode); err != nil {
				t.Fatal(err)
			}
			if !tc.schema {
				if _, err = db.Exec("PRAGMA user_version=1"); err != nil {
					t.Fatal(err)
				}
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			if err = os.Chmod(path, 0640); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			initial, err := os.ReadDir(dir)
			if err != nil || len(initial) != 1 || initial[0].Name() != "archive.db" {
				t.Fatal("not a cleanly closed archive", initial, err)
			}
			err = New().runOrgGrantsOnly(ctx, config.Config{DBPath: path}, &orgWatch{org: "fixture", orgID: 123, primary: "fixture/core"}, func(context.Context, config.Config, *orgWatch) ([]gh.OrgRepository, map[int64]bool, error) {
				t.Fatal("unqualified archive reached census")
				return nil, nil, nil
			})
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("want %q refusal; got %v", tc.reason, err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("archive bytes changed", err)
			}
			st, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if st.Mode().Perm() != 0640 {
				t.Fatalf("archive mode changed: %v", st.Mode())
			}
			files, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range files {
				if f.Name() == "archive.db" {
					continue
				}
				if tc.journalMode == "wal" {
					switch f.Name() {
					case "archive.db-shm":
						continue
					case "archive.db-wal":
						info, e := f.Info()
						if e == nil && info.Size() <= 32 {
							continue
						}
					}
				}
				t.Fatalf("unexpected sidecar, WAL data or dispatch lock after refusal: %s", f.Name())
			}
			db, err = sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var journal string
			if err = db.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != tc.journalMode {
				t.Fatal("changed journal mode", journal, err)
			}
		})
	}
}
