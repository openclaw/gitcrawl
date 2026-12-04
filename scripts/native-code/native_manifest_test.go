//go:build native_code_overlay

package store

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/orgcode"
)

func TestNativeManifestIncumbent(t *testing.T) {
	ctx := context.Background()
	s, e := Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	repo := Repository{Owner: "openclaw", Name: "openclaw", FullName: "openclaw/openclaw", GitHubRepoID: "1103012935", RawJSON: `{"id":1103012935,"node_id":"R23","full_name":"openclaw/openclaw","name":"openclaw","private":false,"visibility":"public","owner":{"login":"openclaw","id":99,"type":"Organization"}}`}
	repo.ID, e = s.UpsertRepository(ctx, repo)
	if e != nil {
		t.Fatal(e)
	}
	clock := time.Now().UTC()
	stamp := func(t time.Time) string { return t.Format(time.RFC3339Nano) }
	gen := func(n int, expires time.Time) {
		t.Helper()
		v := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_login":"openclaw","org_id":"99","generation":"%d","observed_at":%q,"expires_at":%q,"repositories":[{"github_repo_id":"1103012935","node_id":"R23","full_name":"openclaw/openclaw","visibility":"public","membership":"public_org"}]}`, n, stamp(clock.Add(-time.Minute)), stamp(expires))
		if e = s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", v); e != nil {
			t.Fatal(e)
		}
	}
	gen(1, clock.Add(time.Minute))
	snap := CodeSnapshot{RepoID: repo.ID, SourceRoot: "/owned/source.git", GitSHA: strings.Repeat("a", 40), FileCount: 1, ByteCount: 4, IndexedAt: stamp(clock.Add(-time.Hour))}
	tree := strings.Repeat("b", 40)
	docs := []CodeDocument{{Path: "a.go", Text: "code", ContentHash: NativeSHA256([]byte("code")), Language: "go", ByteSize: 4, RepoID: repo.ID, UpdatedAt: snap.IndexedAt}}
	m := orgcode.Receipt{Complete: true, FilesIndexed: 1, BytesIndexed: 4, Digest: orgcode.DigestNext(orgcode.DigestSeed(), orgcode.Member{Path: "a.go", BlobOID: "04698307c196c2cdee0664a4c17421f7f2bfddcd", SHA256: docs[0].ContentHash, Language: "go", ByteSize: 4})}
	evidence := func(branch, commit, sha string, at time.Time) {
		t.Helper()
		v := fmt.Sprintf(`{"status":"incumbent_head_observed","repository":{"github_repo_id":"1103012935","node_id":"R23","full_name":"openclaw/openclaw"},"observed":%q,"head":{"Branch":%q,"Commit":%q,"Tree":%q,"Empty":false}}`, stamp(at), branch, commit, sha)
		if e = s.SetAnalyticsState(ctx, "org_code_progress_v1:1103012935", v); e != nil {
			t.Fatal(e)
		}
	}
	get := func() (OrgCodeReceipt, error) { return s.NativeManifestPlan(ctx, repo, snap, tree, m) }
	commit := func(p OrgCodeReceipt) (int64, bool, *OrgCodeReceipt, error) {
		return s.NativeManifestCommit(ctx, repo, snap, docs, tree, m, p)
	}
	if _, e = get(); e == nil {
		t.Fatal("accepted missing head")
	}
	for _, test := range []struct {
		branch, commit, tree string
		at                   time.Time
	}{{"develop", snap.GitSHA, tree, clock}, {"main", strings.Repeat("c", 40), tree, clock}, {"main", snap.GitSHA, strings.Repeat("d", 40), clock}, {"main", snap.GitSHA, tree, clock.Add(-16 * time.Minute)}} {
		evidence(test.branch, test.commit, test.tree, test.at)
		if _, e = get(); e == nil {
			t.Fatal("accepted mismatched head", test)
		}
	}
	evidence("main", snap.GitSHA, tree, clock)
	p, e := get()
	if e != nil {
		t.Fatal(e)
	}
	prior, e := s.ReplaceCodeSnapshot(ctx, snap, docs)
	if e != nil {
		t.Fatal(e)
	}
	// A legacy path/hash/size row with wrong stored text cannot be adopted.
	if _, e = s.DB().Exec(`UPDATE code_documents SET text_content='fake'`); e != nil {
		t.Fatal(e)
	}
	if _, _, _, e = commit(p); e == nil {
		t.Fatal("adopted wrong text")
	}
	if _, e = s.DB().Exec(`UPDATE code_documents SET text_content='code'`); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec(`CREATE TRIGGER ensure_no_rewrite BEFORE INSERT ON code_documents BEGIN SELECT RAISE(ABORT,'rewrite');END`); e != nil {
		t.Fatal(e)
	}
	id, same, r, e := commit(p)
	if e != nil || !same || r == nil || id != prior || r.SnapshotID != id || r.AcceptedAt == snap.IndexedAt {
		t.Fatal(id, same, r, e)
	}
	exact, _ := s.AnalyticsState(ctx, OrgCodeManifestPrefix+"1103012935")
	ok, e := s.NativeManifestCurrent(ctx, id, p)
	if !ok || e != nil {
		t.Fatal(ok, e)
	}
	if _, _, _, e = commit(p); e != nil {
		t.Fatal(e)
	}
	again, _ := s.AnalyticsState(ctx, OrgCodeManifestPrefix+"1103012935")
	if exact != again {
		t.Fatal("repeat mutated receipt")
	}
	if _, e = s.DB().Exec(`DROP TRIGGER ensure_no_rewrite`); e != nil {
		t.Fatal(e)
	}
	snap.GitSHA = strings.Repeat("c", 40)
	tree = strings.Repeat("d", 40)
	evidence("main", snap.GitSHA, tree, time.Now().UTC())
	p, e = get()
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec(`CREATE TRIGGER fail_receipt BEFORE UPDATE ON analytics_collection_state WHEN NEW.name='org_code_manifest_v1:1103012935' BEGIN SELECT RAISE(ABORT,'receipt');END`); e != nil {
		t.Fatal(e)
	}
	if _, _, _, e = commit(p); e == nil {
		t.Fatal("accepted split transaction")
	}
	old, e := s.LatestCodeSnapshot(ctx, repo.ID)
	if e != nil || old.ID != prior {
		t.Fatal(old, e)
	}
	if _, e = s.DB().Exec(`DROP TRIGGER fail_receipt`); e != nil {
		t.Fatal(e)
	}
	id, same, r, e = commit(p)
	if e != nil || same || r == nil || r.SnapshotID != id || id == prior {
		t.Fatal(id, same, r, e)
	}
	snap.GitSHA = strings.Repeat("e", 40)
	evidence("main", snap.GitSHA, tree, time.Now().UTC())
	p, e = get()
	if e != nil {
		t.Fatal(e)
	}
	gen(2, clock.Add(time.Minute))
	id, same, r, e = commit(p)
	if e != nil || same || r != nil {
		t.Fatal(id, same, r, e)
	}
	remaining, _ := s.AnalyticsState(ctx, OrgCodeManifestPrefix+"1103012935")
	if remaining != "" {
		t.Fatal("stale receipt")
	}
	gen(3, clock.Add(-time.Second))
	if _, e = get(); e == nil {
		t.Fatal("accepted expired grant")
	}
}
