package store

import (
	"encoding/json"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"strings"
	"testing"
	"time"
)

func TestOrgFileSealedAncestorBindsCurrentSourceAndOldSnapshot(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := t.Context()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	if e := s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	file := codeTestMember("release.txt", "historical bytes")
	p = codeTestSeal(p, file)
	if x, e := s.StageOrgCodePage(ctx, p, pageTestSource([]orgcode.Member{file})); e != nil || !x.Ready {
		t.Fatal("stage", x, e)
	}
	stage, at, snapID, ready, e := s.CompletedOrgFileStage(ctx, p.Manifest.Head.RepoID)
	if e != nil || !ready || !at.Equal(p.SourceTime) || stage != p.Manifest.Head {
		t.Fatal("stored source capture", e)
	}
	current := time.Now().UTC()
	p.Ancestry = &OrgCodeAncestry{Snapshot: snapID, NativeRepo: p.LocalRepoID, Repository: stage.RepoID, Branch: stage.Branch, Base: stage.Commit, BaseTree: stage.Tree, Head: strings.Repeat("c", 40), HeadTree: strings.Repeat("d", 40), Observed: current}
	if _, e = s.PromoteOrgCodePage(ctx, p); e == nil {
		t.Fatal("missing current head was published")
	}
	row := map[string]any{"repository": map[string]any{"github_repo_id": stage.RepoID, "node_id": stage.NodeID, "full_name": stage.FullName}, "head": map[string]any{"Branch": stage.Branch, "Commit": p.Ancestry.Head, "Tree": p.Ancestry.HeadTree}, "observed": current}
	b, _ := json.Marshal(row)
	if e = s.SetAnalyticsState(ctx, "org_code_progress_v1:"+stage.RepoID, string(b)); e != nil {
		t.Fatal(e)
	}
	got, e := s.PromoteOrgCodePage(ctx, p)
	if e != nil || got.Commit != stage.Commit || got.Tree != stage.Tree || got.SourceTime != p.SourceTime.UTC().Format(time.RFC3339Nano) {
		t.Fatal("wrong served edition", got, e)
	}
	raw, e := s.AnalyticsState(ctx, fmt.Sprintf("org_code_ancestry_v1:%s:%s:%d:%s", got.GitHubRepoID, got.Commit, got.SnapshotID, current.UTC().Format(time.RFC3339Nano)))
	var receipt OrgCodeAncestry
	if e != nil || json.Unmarshal([]byte(raw), &receipt) != nil || receipt != *p.Ancestry {
		t.Fatal("atomic ancestry", raw, e)
	}
	cleanup, e := s.AnalyticsState(ctx, "org_file_ancestry_prune_v1:"+stage.RepoID)
	var pinned OrgCodeReceipt
	if e != nil || json.Unmarshal([]byte(cleanup), &pinned) != nil || pinned != got {
		t.Fatal("cleanup not committed with exact accepted generation", e)
	}
	snap, e := s.LatestCodeSnapshot(ctx, p.LocalRepoID)
	if e != nil || snap.GitSHA != stage.Commit || snap.FileCount != 1 {
		t.Fatal("reader failed old immutable commit", snap, e)
	}
}
