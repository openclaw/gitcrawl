package cli

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/openclaw/gitcrawl/internal/store"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
)

func TestOrgGitCacheUsesPinnedObjects(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	repo := gh.OrgRepository{ID: 23, NodeID: "fixture-node", FullName: "fixture/peer"}
	src := filepath.Join(root, "source")
	if err := os.Mkdir(src, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", src}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_COUNT=0")
		b, e := cmd.CombinedOutput()
		if e != nil {
			t.Fatal(e, string(b))
		}
		return strings.TrimSpace(string(b))
	}
	git("init", "-q", "-b", "main")
	if e := os.Mkdir(filepath.Join(src, "docs"), 0700); e != nil {
		t.Fatal(e)
	}
	for name, body := range map[string]string{"a.txt": "alpha", "docs/one.txt": "inside", "binary": "\x00bad"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("add", ".")
	git("-c", "user.name=Fixture", "-c", "user.email=a@example.invalid", "commit", "-qm", "fixture")
	head := gh.OrgCodeHead{Branch: "main", Commit: git("rev-parse", "HEAD"), Tree: git("rev-parse", "HEAD^{tree}")}
	rootCode := filepath.Join(root, "org-code-v1")
	stats := new(orgCodeTransfer)
	if c, e := openOrgGitCache(ctx, rootCode, repo, head, stats); e != nil || c != nil {
		t.Fatal("absent cache", e)
	}
	bare := filepath.Join(root, "org-code-git-v1", strconv.FormatInt(repo.ID, 10), head.Commit+".git")
	if e := os.MkdirAll(filepath.Dir(bare), 0700); e != nil {
		t.Fatal(e)
	}
	git("clone", "--bare", "--no-hardlinks", src, bare)
	if err := os.Chmod(bare, 0700); err != nil {
		t.Fatal(err)
	}
	pin := func(r orgGitCacheReceipt) {
		b, _ := json.Marshal(r)
		if e := os.WriteFile(filepath.Join(bare, "gitcrawl-fetch.json"), b, 0600); e != nil {
			t.Fatal(e)
		}
	}
	binding := orgGitCacheReceipt{Source: "managed-github-public-git", ID: "23", Name: repo.FullName, Node: repo.NodeID, Commit: head.Commit, Tree: head.Tree}
	notBound := binding
	notBound.Node = "other"
	pin(notBound)
	if _, e := openOrgGitCache(ctx, rootCode, repo, head, stats); e == nil {
		t.Fatal("wrong owner accepted")
	}
	pin(binding)
	c, e := openOrgGitCache(ctx, rootCode, repo, head, stats)
	if e != nil || c == nil {
		t.Fatal(e)
	}
	defer c.close()
	st, e := orgcode.OpenForGrant(rootCode, "fixture", orgcode.Head{RepoID: "23", NodeID: repo.NodeID, FullName: repo.FullName, Branch: head.Branch, Commit: head.Commit, Tree: head.Tree}, orgcode.Limits{})
	if e != nil {
		t.Fatal(e)
	}
	defer st.Close()
	rec, e := st.Step(ctx, c, orgcode.Budget{MaxWork: 512, MaxRequests: 128, MaxBlobBytes: 2 << 20, MaxDuration: time.Second * 4})
	if e != nil || !rec.Complete || rec.FilesIndexed != 2 || rec.BytesIndexed != 11 || rec.SkippedBinary != 1 {
		t.Fatal(rec, e)
	}
	if stats.CacheTrees != 2 || stats.CacheBlobs != 3 || stats.TreeReads != 0 || stats.BlobReads != 0 {
		t.Fatal("network and cache accounting", stats)
	}
	n := stats.CacheBlobs
	again, e := st.Step(ctx, c, orgcode.Budget{})
	if e != nil || again != rec || stats.CacheBlobs != n {
		t.Fatal("repeat read", again, e)
	}
	stale := head
	stale.Commit = strings.Repeat("a", 40)
	if x, e := openOrgGitCache(ctx, rootCode, repo, stale, stats); e != nil || x != nil {
		t.Fatal("stale cache treated as new head", e)
	}
	if _, e := c.FetchBlob(context.Background(), "--help", 1); e == nil {
		t.Fatal("invalid OID read")
	}
	if _, e := c.FetchBlob(ctx, git("rev-parse", "HEAD:a.txt"), 1); e == nil {
		t.Fatal("incorrect blob length accepted")
	}
}

func TestOrgLocalCacheDeadlineAndHeadRotation(t *testing.T) {
	t.Run("source timeout", func(t *testing.T) {
		bin := t.TempDir()
		script := []byte("#!/bin/sh\nexec /bin/sleep 20\n")
		if err := os.WriteFile(filepath.Join(bin, "git"), script, 0700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", bin)
		for _, tree := range []bool{false, true} {
			c := orgGitCache{dir: bin, turn: t.Context(), stats: new(orgCodeTransfer)}
			ctx, stop := context.WithTimeout(t.Context(), 40*time.Millisecond)
			var err error
			if tree {
				_, err = c.FetchTree(ctx, strings.Repeat("a", 40))
			} else {
				_, err = c.FetchBlob(ctx, strings.Repeat("a", 40), 5)
			}
			stop()
			c.close()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("tree=%v: %v", tree, err)
			}
		}
	})
	t.Run("head priority preserves peer order", func(t *testing.T) {
		s, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		a := gh.OrgRepository{ID: 12, NodeID: "peer", FullName: "openclaw/peer"}
		b := gh.OrgRepository{ID: 1103012935, NodeID: "primary", FullName: "openclaw/openclaw"}
		now := time.Now().UTC()
		order, p := prioritizeOrgCodeHead(t.Context(), s, []gh.OrgRepository{a, b}, now, now.Add(orgCodeMaxIdle))
		if err != nil || !p || order[0] != b || order[1] != a {
			t.Fatal("missing primary not prioritized", order, p, err)
		}
		short, promoted := prioritizeOrgCodeHead(t.Context(), s, []gh.OrgRepository{a, b}, now, now.Add(6*time.Second))
		if promoted || short[0] != a {
			t.Fatal("six-second window gave peer time to flagship", short, promoted)
		}
		record, _ := json.Marshal(orgCodeProgress{Repository: binding(b), NextCheck: now.Add(time.Minute)})
		if err = s.SetAnalyticsState(t.Context(), "org_code_progress_v1:1103012935", string(record)); err != nil {
			t.Fatal(err)
		}
		order, p = prioritizeOrgCodeHead(t.Context(), s, []gh.OrgRepository{a, b}, now, now.Add(orgCodeMaxIdle))
		if err != nil || p || order[0] != a || order[1] != b {
			t.Fatal("fresh primary disturbed rotation", order, p, err)
		}
		if err := s.SetAnalyticsState(t.Context(), "org_code_progress_v1:1103012935", "malformed"); err != nil {
			t.Fatal(err)
		}
		peers := []gh.OrgRepository{a, b}
		var cursor int64
		// Emulate two ordinary passes, taking one regular slot each time.
		for _, want := range []int64{a.ID, b.ID} {
			sorted, e := orgCodeOrder(peers, cursor)
			if e != nil {
				t.Fatal(e)
			}
			got, p := prioritizeOrgCodeHead(t.Context(), s, sorted, now, now.Add(orgCodeMaxIdle))
			if e != nil || p || got[0].ID != want {
				t.Fatal("broken optional head affected peer rotation", got, p, e)
			}
			cursor = got[0].ID
		}

	})
}
