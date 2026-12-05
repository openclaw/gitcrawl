package cli

import (
	"encoding/json"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
	"time"
)

func TestNativeFileOwnerSharesReadyAcquisitionAndColdDiscovery(t *testing.T) {
	ctx := t.Context()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "file-source.db"))
	defer s.Close()
	if e := s.SetAnalyticsState(ctx, store.OrgCodePagingMode, "enabled"); e != nil {
		t.Fatal(e)
	}
	w := &orgWatch{org: "fixture"}
	var live []gh.OrgRepository
	for i := 1; i <= 3; i++ {
		r := gh.OrgRepository{ID: int64(i), NodeID: fmt.Sprintf("N%d", i), FullName: fmt.Sprintf("fixture/r%d", i)}
		live = append(live, r)
		if i == 3 {
			continue
		} // The new public peer has no history, progress or file rows yet.
		if _, e := s.UpsertRepository(ctx, store.Repository{Owner: "fixture", Name: fmt.Sprintf("r%d", i), FullName: r.FullName, GitHubRepoID: fmt.Sprint(i), RawJSON: "{}"}); e != nil {
			t.Fatal(e)
		}
		p := orgCodeProgress{Repository: binding(r), Head: gh.OrgCodeHead{Commit: fmt.Sprintf("%040x", i), Branch: "main", Tree: fmt.Sprintf("%040x", i+10)}, Status: "staging", Observed: time.Now().UTC()}
		raw, _ := json.Marshal(p)
		if e := s.SetAnalyticsState(ctx, "org_code_progress_v1:"+fmt.Sprint(i), string(raw)); e != nil {
			t.Fatal(e)
		}
		if i == 1 {
			if e := s.SetAnalyticsState(ctx, "org_code_page_v1:1", `{"Digest":"a","Manifest":"a"}`); e != nil {
				t.Fatal(e)
			}
		}
	}
	for _, id := range []int64{1, 2, 1, 3, 1} {
		choice, e := nextSourceFileTurn(ctx, s, w, live, nil)
		if e != nil || choice.repo.ID != id {
			t.Fatal("ordinary class rotation", choice.repo.ID, id, e)
		}
		raw, _ := json.Marshal(choice.cursor)
		if e = s.SetAnalyticsState(ctx, "org_file_owner_cursor_v1:fixture", string(raw)); e != nil {
			t.Fatal(e)
		}
	}
}
