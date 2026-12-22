package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openclaw/gitcrawl/internal/store"
)

func argumentHome(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Chdir(dir)
	for _, key := range []string{"HOME", "USERPROFILE", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME"} {
		t.Setenv(key, dir)
	}
	t.Setenv("GITCRAWL_CONFIG", "")
	t.Setenv("GITCRAWL_DB_PATH", "")
	return dir
}

func argumentFixture(t *testing.T) string {
	t.Helper()
	dir := argumentHome(t)
	ctx := t.Context()
	a := New()
	a.Stdout = io.Discard
	if err := a.Run(ctx, []string{"init", "--db", "scoped.db"}); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, filepath.Join(dir, "scoped.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"one", "two"} {
		id, err := st.UpsertRepository(ctx, store.Repository{Owner: "demo", Name: name, FullName: "demo/" + name, RawJSON: "{}", UpdatedAt: "2026-07-03T00:00:00Z"})
		if err != nil {
			t.Fatal(err)
		}
		if name == "one" {
			for i, state := range []string{"open", "closed"} {
				thread := coverageThread(id, i+1, "issue")
				thread.State = state
				if _, err := st.UpsertThread(ctx, thread); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func argumentFiles(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	files := map[string][32]byte{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		files[path] = sha256.Sum256(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestDashLeadingQuery(t *testing.T) {
	dir := argumentHome(t)
	query := "- first item\n- second item"
	seedPortableThread(t, filepath.Join(dir, "scoped.db"), 77, query)
	a := New()
	a.Stdout = io.Discard
	if err := a.Run(t.Context(), []string{"init", "--db", "scoped.db"}); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	a.Stdout = &out
	if err := a.Run(t.Context(), []string{"search", "openclaw/openclaw", "--query", query, "--json"}); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Query string
		Hits  []store.SearchHit
	}
	if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.Query != query || len(result.Hits) != 1 || result.Hits[0].Number != 77 {
		t.Fatalf("dash-leading search returned %s, %v", out.String(), err)
	}
}

func TestArgumentSafety(t *testing.T) {
	for _, tc := range []struct {
		args []string
		help string
	}{
		{[]string{"init", "--db", "--help"}, "init"},
		{[]string{"init", "--db", "--json"}, ""},
		{[]string{"init", "--db", ""}, ""},
		{[]string{"configure", "--embed-base-url", "--help"}, "configure"},
		{[]string{"--config", "", "configure", "--summary-model", "synthetic"}, ""},
		{[]string{"coverage", "--repos", "", "--json"}, ""},
		{[]string{"threads", "demo/one", "--limit", "", "--json"}, ""},
		{[]string{"search", "issues", "-R", "demo/one", "--state", "", "--json", "number,title"}, ""},
		{[]string{"search", "issues", "", "-R", "demo/one", "--json", "number,title"}, ""},
		{[]string{"version", "--help"}, "version"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			dir := argumentFixture(t)
			before := argumentFiles(t, dir)
			a := New()
			a.githubAuthTokenLookup = func(context.Context) (string, error) {
				t.Fatal("unexpected credentials lookup")
				return "", nil
			}
			var out bytes.Buffer
			a.Stdout = &out
			err := a.Run(t.Context(), tc.args)
			if !maps.Equal(before, argumentFiles(t, dir)) {
				t.Error("changed the configured archive, config or files")
			}
			if tc.help != "" {
				if err != nil || !strings.Contains(out.String(), "Usage:") || !strings.Contains(out.String(), "gitcrawl "+tc.help) {
					t.Errorf("expected help, got %v, %.160s", err, out.String())
				}
			} else if ExitCode(err) != 2 || out.Len() != 0 {
				t.Errorf("expected usage error, got %v, %.160s", err, out.String())
			}
		})
	}
}
