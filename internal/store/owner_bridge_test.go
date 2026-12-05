//go:build native_code_overlay

package store

import (
	"fmt"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"strings"
	"testing"
	"time"
)

// Same native source schema. The unchanged incumbent planner sees exactly the
// persisted result of a checked history transaction, not the incoming payload.
func TestOwnerRetentionCommonManifestGate(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, ctx)
	defer s.Close()
	_, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano))
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now().UTC()
	r := Repository{Owner: "openclaw", Name: "openclaw", FullName: "openclaw/openclaw", GitHubRepoID: "1103012935", RawJSON: `{"id":1103012935,"node_id":"R23","full_name":"openclaw/openclaw","private":false,"visibility":"public","owner":{"id":99,"login":"openclaw","type":"Organization"}}`}
	write := func() {
		t.Helper()
		if e = s.WithTx(ctx, func(tx *Store) error {
			r.ID, e = tx.WritePinnedOrgHistoryRepo(ctx, r, "R23", 99, true, false)
			return e
		}); e != nil {
			t.Fatal(e)
		}
	}
	write()
	snap := CodeSnapshot{RepoID: r.ID, GitSHA: strings.Repeat("a", 40), SourceRoot: "/fixture"}
	tree := strings.Repeat("b", 40)
	m := orgcode.Receipt{Complete: true, Digest: orgcode.DigestSeed()}
	g := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_login":"openclaw","org_id":"99","generation":"1","observed_at":%q,"expires_at":%q,"repositories":[{"github_repo_id":"1103012935","node_id":"R23","full_name":"openclaw/openclaw","visibility":"public","membership":"public_org"}]}`, now.Add(-time.Second).Format(time.RFC3339Nano), now.Add(time.Minute).Format(time.RFC3339Nano))
	set := func(k, v string) {
		t.Helper()
		if e = s.SetAnalyticsState(ctx, k, v); e != nil {
			t.Fatal(e)
		}
	}
	grant := "org_watch_public_v1:openclaw"
	set(grant, g)
	head := func(at time.Time) {
		set("org_code_progress_v1:1103012935", fmt.Sprintf(`{"status":"incumbent_head_observed","repository":{"github_repo_id":"1103012935","node_id":"R23","full_name":"openclaw/openclaw"},"observed":%q,"head":{"Branch":"main","Commit":%q,"Tree":%q,"Empty":false}}`, at.Format(time.RFC3339Nano), snap.GitSHA, tree))
	}
	plan := func(want bool) {
		t.Helper()
		_, e = s.NativeManifestPlan(ctx, r, snap, tree, m)
		if (e == nil) != want {
			t.Fatalf("wanted plan=%v, err=%v", want, e)
		}
	}
	head(now)
	plan(false)
	if _, e = s.BindOrgCodeHeadOwner(ctx, r.Owner, "99", r.GitHubRepoID, "R23", r.FullName, now); e != nil {
		t.Fatal(e)
	}
	write()
	plan(true)
	head(now.Add(-16 * time.Minute))
	write()
	plan(false)
	head(now)
	set(grant, strings.Replace(g, `"complete":true`, `"complete":false`, 1))
	write()
	plan(false)
	set(grant, g)
	plan(true)
}
