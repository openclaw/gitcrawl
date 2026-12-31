package cli

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestLocalRetirementCatchesUpWithoutNewHeadOrPreparation(t *testing.T) {
	ctx := t.Context()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "retired.db"))
	defer s.Close()
	if _, err := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, store.ChangeContractEnableOptions{Version: 4}); err != nil {
		t.Fatal(err)
	}
	if err := s.EnableOrgCodePaging(ctx); err != nil {
		t.Fatal(err)
	}
	w := &orgWatch{org: "fixture", orgID: 99}
	// No provider grant or collection window exists. Pure retirement must
	// still drain while staging receives no admitted context.
	ctx = context.WithValue(ctx, nativeLiveModelKey{}, w)
	var live []gh.OrgRepository
	var keep []int64
	for repo := 1; repo <= 3; repo++ {
		r := gh.OrgRepository{ID: int64(100 + repo), NodeID: fmt.Sprintf("N%d", repo), FullName: fmt.Sprintf("fixture/r%d", repo)}
		if repo == 3 {
			r.ID = 1103012935 // The separate flagship publisher retains ownership.
		}
		if repo < 3 {
			live = append(live, r)
		}
		id, err := s.UpsertRepository(ctx, store.Repository{Owner: "fixture", Name: fmt.Sprintf("r%d", repo), FullName: r.FullName, GitHubRepoID: fmt.Sprint(r.ID), RawJSON: "{}"})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SetAnalyticsState(ctx, "org_code_page_writer_v1", fmt.Sprint(id)); err != nil {
			t.Fatal(err)
		}
		for _, root := range []string{store.OrgCodeRetiredRoot, "github:current", store.OrgCodeStageRoot} {
			var snap int64
			err = s.DB().QueryRow(`insert into code_snapshots(repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) values(?,?,?,0,1025,1025,'') returning id`, id, root, "commit").Scan(&snap)
			if err != nil {
				t.Fatal(err)
			}
			if root != store.OrgCodeRetiredRoot || repo == 3 {
				keep = append(keep, snap)
			}
			_, err = s.DB().Exec(`with recursive n(v) as (select 1 union all select v+1 from n where v<1025) insert into code_documents(snapshot_id,repo_id,path,language,content_hash,text_content,byte_size,updated_at) select ?,?,printf('%04d.go',v),'go','hash','x',1,'' from n`, snap, id)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := s.DB().Exec("delete from analytics_collection_state where name='org_code_page_writer_v1'"); err != nil {
		t.Fatal(err)
	}
	app := New()
	remaining := func(repo int) int {
		return sliceCount(t, s, fmt.Sprintf("select count(*) from code_documents d join code_snapshots c on c.id=d.snapshot_id where c.repo_id=%d and c.source_root='gitcrawl:retired-v1'", repo))
	}
	corrupt := func(size int) {
		t.Helper()
		if err := s.SetAnalyticsState(ctx, "org_code_page_writer_v1", "1"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB().Exec("update code_documents set byte_size=? where id=(select min(id) from code_documents where snapshot_id=1)", size); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB().Exec("delete from analytics_collection_state where name='org_code_page_writer_v1'"); err != nil {
			t.Fatal(err)
		}
	}
	corrupt(-1)
	if worked, err := app.advanceLocalRetiredCodePage(ctx, s, w); err == nil || worked || remaining(1) != 1025 {
		t.Fatalf("invalid retired member was accepted: %v %v", worked, err)
	}
	if worked, err := app.advanceLocalRetiredCodePage(ctx, s, w); err != nil || !worked || remaining(2) != 513 {
		t.Fatalf("failed retirement starved another repository: %v %v", worked, err)
	}
	corrupt(1)
	if err := s.SetAnalyticsState(ctx, "org_local_file_retired_last_v1:fixture", ""); err != nil {
		t.Fatal(err)
	}
	first := true
	for turn := 0; turn < 7; turn++ {
		worked, retired, err := app.advanceLocalFileTurn(ctx, nil, s, w, live, map[string]bool{}, first)
		if err != nil || !worked || !retired {
			t.Fatalf("turn %d: worked=%v retired=%v err=%v", turn, worked, retired, err)
		}
		first = !retired
		if turn == 0 && (remaining(1) != 513 || remaining(2) != 513) {
			t.Fatal("first retirement was unbounded or touched both repositories")
		}
		if turn == 1 && (remaining(1) != 513 || remaining(2) != 1) {
			t.Fatal("retirement did not rotate repositories")
		}
	}
	if remaining(1) != 0 || remaining(2) != 0 || remaining(3) != 1025 {
		t.Fatal("retirement did not converge within the live scope")
	}
	for _, snap := range keep {
		if n := sliceCount(t, s, fmt.Sprintf("select count(*) from code_documents where snapshot_id=%d", snap)); n != 1025 {
			t.Fatalf("protected snapshot %d changed: %d", snap, n)
		}
	}
	if worked, _, err := app.advanceLocalFileTurn(ctx, nil, s, w, live, map[string]bool{}, true); err != nil || worked {
		t.Fatalf("empty retirement spun: %v %v", worked, err)
	}
	if err := s.PauseOrgCodePaging(ctx); err != nil {
		t.Fatal(err)
	}
	if worked, err := app.advanceLocalRetiredCodePage(ctx, s, w); err != nil || worked {
		t.Fatalf("paused retirement ran: %v %v", worked, err)
	}
	if worked, _, err := app.advanceLocalFileTurn(cancelledContext(), nil, s, w, live, map[string]bool{}, true); err != context.Canceled || worked {
		t.Fatalf("cancelled retirement ran: %v %v", worked, err)
	}
}

func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}
