package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
)

type coverageFixture struct {
	t     *testing.T
	s     *store.Store
	g     orgPublicSnapshot
	b     orgBinding
	local int64
	at    time.Time
	cfg   config.Config
}

func newCoverageFixture(t *testing.T) *coverageFixture {
	t.Setenv("TMPDIR", "")
	t.Helper()
	path := filepath.Join(t.TempDir(), "org ?# db")
	s, e := store.Open(t.Context(), path)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close() })
	f := &coverageFixture{t: t, s: s, b: orgBinding{"7", "R_7", "example/test"}, at: time.Now().UTC().Add(-time.Minute), cfg: config.Config{DBPath: path}}
	f.g = orgPublicSnapshot{Schema: "gitcrawl.org-public-grants.v1", Complete: true, OrgLogin: "example", OrgID: "42", Generation: "3", Observed: f.at.Format(time.RFC3339Nano), Expires: f.at.Add(orgFreshness).Format(time.RFC3339Nano), Repositories: []orgGrant{{f.b, "public", "installation"}}}
	f.put("org_watch_public_v1:example", f.g)
	f.local, e = s.UpsertRepository(t.Context(), store.Repository{Owner: "example", Name: "test", FullName: f.b.Name, GitHubRepoID: f.b.ID, RawJSON: `{"id":7,"node_id":"R_7","full_name":"example/test","private":false,"visibility":"public","owner":{"id":42,"type":"Organization","login":"example"},"description":"DO_NOT_PRINT"}`})
	if e != nil {
		t.Fatal(e)
	}
	return f
}
func (f *coverageFixture) put(key string, v any) {
	f.t.Helper()
	raw, e := json.Marshal(v)
	if e != nil {
		f.t.Fatal(e)
	}
	if e = f.s.SetAnalyticsState(f.t.Context(), key, string(raw)); e != nil {
		f.t.Fatal(e)
	}
}
func (f *coverageFixture) exec(q string, args ...any) {
	f.t.Helper()
	if _, e := f.s.DB().ExecContext(f.t.Context(), q, args...); e != nil {
		f.t.Fatal(e)
	}
}
func (f *coverageFixture) report(ok bool) coverageReport {
	f.t.Helper()
	app := New()
	var out bytes.Buffer
	app.Stdout = &out
	e := app.orgCodeCoverage(f.t.Context(), f.cfg, "example", 42)
	if (e == nil) != ok || (!ok && out.Len() > 0) || strings.Contains(out.String(), "DO_NOT_PRINT") {
		f.t.Fatalf("success=%v, error=%v, bytes=%d", ok, e, out.Len())
	}
	var r coverageReport
	if ok {
		if e = json.Unmarshal(out.Bytes(), &r); e != nil {
			f.t.Fatal(e)
		}
	}
	return r
}
func (f *coverageFixture) commit() store.OrgCodeReceipt {
	f.t.Helper()
	h := orgcode.Head{RepoID: f.b.ID, NodeID: f.b.Node, FullName: f.b.Name, Branch: "trunk", Commit: strings.Repeat("a", 40), Tree: strings.Repeat("b", 40)}
	m := orgcode.Receipt{Complete: true, Head: h, Digest: orgcode.DigestSeed(), SkippedBinary: 1}
	r, e := f.s.PublishOrgCodeManifest(f.t.Context(), store.OrgCodePublication{OrgLogin: "example", OrgID: "42", LocalRepoID: f.local, SourceTime: f.at.Add(time.Second), Manifest: m}, func(context.Context, func(orgcode.Member) error) error { return nil })
	if e != nil {
		f.t.Fatal(e)
	}
	return r
}
func (f *coverageFixture) progress(head gh.OrgCodeHead, at time.Time, status string) {
	f.put("org_code_progress_v1:"+f.b.ID, orgCodeProgress{Repository: f.b, Head: head, Observed: at, Status: status})
}
func TestOrgCodeCoveragePublicationAndMovement(t *testing.T) {
	f := newCoverageFixture(t)
	if r := f.report(true); r.Counts["unobserved"] != 1 || r.Granted != 1 || r.LocallyVerified != 1 || r.Accepted != 0 {
		t.Fatal(r)
	}
	a := f.commit()
	h := gh.OrgCodeHead{Branch: a.Branch, Commit: a.Commit, Tree: a.Tree}
	f.progress(h, f.at.Add(2*time.Second), "unchanged")
	r := f.report(true)
	if r.Complete != 1 || r.Counts["complete_empty"] != 1 || r.Repositories[0].Accepted == nil || *r.Repositories[0].Accepted != a || r.Repositories[0].Observed == a.SourceTime {
		t.Fatal(r)
	}
	h.Commit = strings.Repeat("c", 40)
	for _, state := range []string{"staging", "ready", "policy_limit", "disk_pressure", "cache_pressure"} {
		f.progress(h, f.at.Add(3*time.Second), state)
		r = f.report(true)
		if r.Complete != 0 || r.Accepted != 1 || r.Counts[state] != 1 || r.Repositories[0].Head.Commit != h.Commit || r.Repositories[0].Accepted.Commit != a.Commit {
			t.Fatal(r)
		}
	}
	if e := f.s.PublishOrgCodeUnborn(t.Context(), "example", "42", f.local, "7", "R_7", "example/test", f.at.Add(4*time.Second)); e != nil {
		t.Fatal(e)
	}
	r = f.report(true)
	if r.Complete != 0 || r.Accepted != 0 || r.Counts["unborn"] != 1 || !r.Repositories[0].Head.Empty || r.Repositories[0].Unborn == nil {
		t.Fatal(r)
	}
}
func TestOrgCodeCoverageMissingAndWithdrawn(t *testing.T) {
	f := newCoverageFixture(t)
	f.commit()
	f.g.Repositories = []orgGrant{{orgBinding{"19", "R_19", "example/new"}, "public", "public_org"}}
	f.put("org_watch_public_v1:example", f.g)
	f.exec(`UPDATE analytics_collection_state SET value='malformed withdrawn record' WHERE name=?`, store.OrgCodeManifestPrefix+"7")
	r := f.report(true)
	if r.Granted != 1 || r.LocallyVerified != 0 || r.Complete != 0 || r.Accepted != 0 || r.Counts["pending_binding"] != 1 || r.Repositories[0].ID != "19" {
		t.Fatal(r)
	}
	f.g.Repositories = []orgGrant{}
	f.put("org_watch_public_v1:example", f.g)
	if r = f.report(true); len(r.Repositories) != 0 || r.Granted != 0 {
		t.Fatal(r)
	}
}
func TestOrgCodeCoverageBindingAndEvidenceDenials(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*coverageFixture)
	}{
		{"expired grant", func(f *coverageFixture) {
			f.g.Expires = f.at.Format(time.RFC3339Nano)
			f.put("org_watch_public_v1:example", f.g)
		}},
		{"duplicated grant ID", func(f *coverageFixture) {
			f.g.Repositories = append(f.g.Repositories, f.g.Repositories[0])
			f.put("org_watch_public_v1:example", f.g)
		}},
		{"duplicate grant key", func(f *coverageFixture) {
			f.exec(`UPDATE analytics_collection_state SET value=replace(value,'"complete":true','"Complete":false,"complete":true') WHERE name='org_watch_public_v1:example'`)
		}},
		{"local private", func(f *coverageFixture) {
			f.exec(`UPDATE repositories SET raw_json=json_set(raw_json,'$.visibility','private')`)
		}},
		{"owner mismatch", func(f *coverageFixture) {
			f.exec(`UPDATE repositories SET raw_json=json_set(raw_json,'$.owner.id',43)`)
		}},
		{"duplicate local metadata", func(f *coverageFixture) {
			f.exec(`UPDATE repositories SET raw_json=replace(raw_json,'"private":false','"PRIVATE":true,"private":false')`)
		}},
		{"raw identity collision", func(f *coverageFixture) {
			f.exec(`INSERT INTO repositories(owner,name,full_name,github_repo_id,raw_json,updated_at) VALUES('other','other','other/other','77','{"node_id":"other","id":7}','now')`)
		}},
		{"missing zero field", func(f *coverageFixture) {
			f.commit()
			f.exec(`UPDATE analytics_collection_state SET value=json_remove(value,'$.skipped_large') WHERE name=?`, store.OrgCodeManifestPrefix+"7")
		}},
		{"invalid digest", func(f *coverageFixture) {
			a := f.commit()
			a.ManifestSHA256 = strings.Repeat("f", 64)
			f.put(store.OrgCodeManifestPrefix+"7", a)
		}},
		{"superseded snapshot", func(f *coverageFixture) {
			f.commit()
			f.exec(`INSERT INTO code_snapshots(repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) VALUES(?, 'other','bad',1,0,0,'9999')`, f.local)
		}},
		{"inconsistent clean flag", func(f *coverageFixture) { f.commit(); f.exec(`UPDATE code_snapshots SET worktree_dirty=1`) }},
		{"missing manifest for unchanged", func(f *coverageFixture) {
			f.progress(gh.OrgCodeHead{Branch: "main", Commit: strings.Repeat("a", 40), Tree: strings.Repeat("b", 40)}, f.at, "unchanged")
		}},
		{"foreign checkpoint", func(f *coverageFixture) {
			f.put("org_code_progress_v1:7", orgCodeProgress{Repository: orgBinding{"7", "R_other", "example/test"}, Status: "staging", Observed: f.at})
		}},
		{"unknown refusal not inferred", func(f *coverageFixture) { f.progress(gh.OrgCodeHead{Empty: true}, f.at, "head_unavailable") }},
	} {
		t.Run(tc.name, func(t *testing.T) { f := newCoverageFixture(t); tc.change(f); f.report(false) })
	}
}
func TestOrgCodeCoverageLegacyAndIncompleteOwner(t *testing.T) {
	f := newCoverageFixture(t)
	f.exec(`INSERT INTO code_snapshots(repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) VALUES(?,'private/path/DO_NOT_PRINT','sha',0,500,800,'yesterday')`, f.local)
	r := f.report(true)
	if r.Counts["legacy_only"] != 1 || r.Complete != 0 {
		t.Fatal(r)
	}
	f.exec(`UPDATE repositories SET raw_json=json_remove(raw_json,'$.owner')`)
	r = f.report(true)
	if r.Counts["pending_binding"] != 1 || r.LocallyVerified != 0 {
		t.Fatal(r)
	}
}
func TestOrgCodeCoverageNoProvisionAndExpiryAtDelivery(t *testing.T) {
	app := New()
	var out bytes.Buffer
	app.Stdout = &out
	path := filepath.Join(t.TempDir(), "missing.db")
	if e := app.orgCodeCoverage(t.Context(), config.Config{DBPath: path}, "example", 42); e == nil {
		t.Fatal("missing archive accepted")
	}
	if _, e := os.Stat(path); !os.IsNotExist(e) {
		t.Fatalf("missing path: %v", e)
	}
	at := time.Now()
	calls := 0
	clock := func() time.Time {
		calls++
		if calls == 1 {
			return at
		}
		return at.Add(time.Second)
	}
	if e := app.writeOrgCodeCoverage(t.Context(), coverageReport{}, at.Add(time.Second), clock); e == nil || out.Len() != 0 {
		t.Fatal("expired delivery produced output")
	}
}

func TestOrgCodeCoverageIncumbentQualification(t *testing.T) {
	f := newCoverageFixture(t)
	f.g.OrgLogin = "openclaw"
	f.b = orgBinding{"1103012935", "R_7", "openclaw/openclaw"}
	f.g.Repositories[0].orgBinding = f.b
	f.put("org_watch_public_v1:openclaw", f.g)
	f.exec(`UPDATE repositories SET owner='openclaw',name='openclaw',full_name=?,github_repo_id=?,raw_json=json_set(raw_json,'$.owner.login','openclaw','$.full_name',?,'$.id',1103012935)`, f.b.Name, f.b.ID, f.b.Name)
	at := f.at.Add(30 * time.Second)
	h := gh.OrgCodeHead{Branch: "main", Commit: strings.Repeat("a", 40), Tree: strings.Repeat("b", 40)}
	f.progress(h, at, "incumbent_head_observed")
	stamp := f.at.Add(-time.Hour).Format(time.RFC3339Nano)
	f.exec(`INSERT INTO code_snapshots(id,repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) VALUES(1,?,'/private/DO_NOT_PRINT',?,0,1,12,?)`, f.local, h.Commit, stamp)
	f.exec(`INSERT INTO code_documents(snapshot_id,repo_id,path,language,content_hash,text_content,byte_size,updated_at) VALUES(1,?,'DO_NOT_PRINT.txt','text',?,'DO_NOT_PRINT',12,?)`, f.local, strings.Repeat("c", 64), stamp)
	run := func() coverageReport {
		t.Helper()
		app := New()
		var buf bytes.Buffer
		app.Stdout = &buf
		if e := app.orgCodeCoverage(t.Context(), f.cfg, "openclaw", 42); e != nil || strings.Contains(buf.String(), "DO_NOT_PRINT") {
			t.Fatalf("report: %v", e)
		}
		var r coverageReport
		if e := json.Unmarshal(buf.Bytes(), &r); e != nil {
			t.Fatal(e)
		}
		return r
	}
	if r := run(); r.Counts["legacy_only"] != 1 || r.Complete != 0 {
		t.Fatal(r)
	}
	a := store.OrgCodeReceipt{Schema: "gitcrawl.org-code-manifest.v1", Status: "complete", OrgLogin: "openclaw", OrgID: "42", GitHubRepoID: f.b.ID, NodeID: f.b.Node, FullName: f.b.Name, RepoID: f.local, SnapshotID: 1, Branch: h.Branch, Commit: h.Commit, Tree: h.Tree, ManifestSHA256: strings.Repeat("d", 64), FilesIndexed: 1, BytesIndexed: 12, SourceTime: at.Format(time.RFC3339Nano), AcceptedAt: at.Add(time.Second).Format(time.RFC3339Nano), GrantGeneration: "2"}
	f.put(store.OrgCodeManifestPrefix+f.b.ID, a)
	if r := run(); r.Counts["complete"] != 1 || r.Repositories[0].SnapshotAt != stamp || r.Files != 1 || r.Bytes != 12 {
		t.Fatal(r)
	}
	h.Commit = strings.Repeat("c", 40)
	f.progress(h, at.Add(time.Second), "incumbent_head_observed")
	if r := run(); r.Complete != 0 || r.Counts["pending"] != 1 || r.Accepted != 1 || r.Files != 0 {
		t.Fatal(r)
	}
}

func TestOrgCodeCoverageCatalogBoundFailsClosed(t *testing.T) {
	f := newCoverageFixture(t)
	f.exec(`WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<?) INSERT INTO repositories(owner,name,full_name,raw_json,updated_at) SELECT 'other',cast(i AS TEXT),'other/'||i,'{}','now' FROM ids`, coverageCatalogLimit)
	f.report(false)
}
