package store

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/orgcode"
)

const codeMeta = `{"id":23,"node_id":"R23","full_name":"org/project","name":"project","private":false,"visibility":"public","owner":{"login":"org","id":99,"type":"Organization"}}`

func codeTestMember(path, text string) orgcode.Member {
	return orgcode.Member{Path: path, Text: text, Language: "go", SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(text))), BlobOID: fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("blob %d\x00%s", len(text), text)))), ByteSize: int64(len(text))}
}
func codeTestStream(rows ...orgcode.Member) OrgCodeIterator {
	return func(ctx context.Context, fn func(orgcode.Member) error) error {
		for _, r := range rows {
			if err := fn(r); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
}
func codeTestSeal(p OrgCodePublication, rows ...orgcode.Member) OrgCodePublication {
	m := &p.Manifest
	m.Complete = true
	m.FilesIndexed = len(rows)
	m.BytesIndexed = 0
	m.Digest = orgcode.DigestSeed()
	for _, r := range rows {
		m.BytesIndexed += r.ByteSize
		m.Digest = orgcode.DigestNext(m.Digest, r)
	}
	return p
}
func codeTestSetup(t *testing.T) (*Store, OrgCodePublication, string) {
	t.Helper()
	ctx := context.Background()
	s := openTestStore(t, ctx)
	t.Cleanup(func() { s.Close() })
	id, err := s.UpsertRepository(ctx, Repository{Owner: "org", Name: "project", FullName: "org/project", GitHubRepoID: "23", RawJSON: codeMeta})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	grant := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_login":"org","org_id":"99","generation":"4","observed_at":%q,"expires_at":%q,"repositories":[{"github_repo_id":"23","node_id":"R23","full_name":"org/project","visibility":"public","membership":"public_org"}]}`, now.Format(time.RFC3339Nano), now.Add(5*time.Minute).Format(time.RFC3339Nano))
	if err = s.SetAnalyticsState(ctx, "org_watch_public_v1:org", grant); err != nil {
		t.Fatal(err)
	}
	return s, OrgCodePublication{OrgLogin: "org", OrgID: "99", LocalRepoID: id, SourceTime: now.Add(-time.Minute), Manifest: orgcode.Receipt{Head: orgcode.Head{RepoID: "23", NodeID: "R23", FullName: "org/project", Branch: "main", Commit: strings.Repeat("a", 40), Tree: strings.Repeat("b", 40)}}}, grant
}
func codeTestPublish(t *testing.T, s *Store, p OrgCodePublication, rows ...orgcode.Member) OrgCodeReceipt {
	t.Helper()
	r, err := s.PublishOrgCodeManifest(context.Background(), p, codeTestStream(rows...))
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func codeTestNext(p OrgCodePublication) OrgCodePublication {
	p.SourceTime = p.SourceTime.Add(time.Second)
	p.Manifest.Head.Commit = strings.Repeat("c", 40)
	p.Manifest.Head.Tree = strings.Repeat("d", 40)
	return p
}
func codeTestPersisted(t *testing.T, s *Store, r OrgCodeReceipt) {
	t.Helper()
	ctx := context.Background()
	raw, err := s.AnalyticsState(ctx, OrgCodeManifestPrefix+r.GitHubRepoID)
	if err != nil {
		t.Fatal(err)
	}
	var actual OrgCodeReceipt
	if err = json.Unmarshal([]byte(raw), &actual); err != nil || actual != r {
		t.Fatalf("stored receipt differs: %+v %v", actual, err)
	}
	snap, err := s.LatestCodeSnapshot(ctx, r.RepoID)
	if err != nil || snap.ID != r.SnapshotID || snap.GitSHA != r.Commit || snap.WorktreeDirty || snap.FileCount != r.FilesIndexed || snap.ByteCount != r.BytesIndexed {
		t.Fatalf("snapshot %+v: %v", snap, err)
	}
}

func TestOrgCodePublicationGoldenAndPruning(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := context.Background()
	old := codeTestMember("old.go", "package color\n")
	p = codeTestSeal(p, old)
	if p.Manifest.Digest != "8abdf1c890ef6c791a01a7529ddf2c93787eb33130d5b119bf3b67af0d3ba11e" {
		t.Fatal(p.Manifest.Digest)
	}
	r := codeTestPublish(t, s, p, old)
	if r.Schema != "gitcrawl.org-code-manifest.v1" || r.Status != "complete" || r.GitHubRepoID != "23" || r.GrantGeneration != "4" {
		t.Fatal(r)
	}
	codeTestPersisted(t, s, r)
	reuse := old
	reuse.Text = ""
	dup := codeTestPublish(t, s, p, reuse)
	if dup != r {
		t.Fatal("identical manifest created new receipt")
	}
	// Existing unrestricted writer and FTS readers continue working for unrelated rows.
	other, err := s.UpsertRepository(ctx, Repository{Owner: "else", Name: "other", FullName: "else/other", RawJSON: "{}"})
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := s.ReplaceCodeSnapshot(ctx, CodeSnapshot{RepoID: other, GitSHA: "legacy", WorktreeDirty: true, FileCount: 1}, []CodeDocument{{Path: "legacy.go", Text: "unrelated"}})
	if err != nil {
		t.Fatal(err)
	}
	renamed := old
	renamed.Path = "renamed.go"
	next := codeTestSeal(codeTestNext(p), renamed)
	nr := codeTestPublish(t, s, next, renamed)
	if nr.SnapshotID == r.SnapshotID {
		t.Fatal("new immutable generation reused ID")
	}
	var paths string
	if err = s.DB().QueryRow(`SELECT group_concat(path) FROM code_documents WHERE repo_id=?`, r.RepoID).Scan(&paths); err != nil || paths != "renamed.go" {
		t.Fatal(paths, err)
	}
	if _, err = s.PublishOrgCodeManifest(ctx, p, codeTestStream(old)); err == nil {
		t.Fatal("older head replaced newer receipt")
	}
	codeTestPersisted(t, s, nr)
	empty := codeTestSeal(next)
	empty.Manifest.Head.Commit = strings.Repeat("e", 40)
	empty.Manifest.Head.Tree = strings.Repeat("f", 40)
	empty.SourceTime = empty.SourceTime.Add(time.Second)
	empty.Manifest.SkippedBinary = 2
	empty.Manifest.SkippedLarge = 1
	er := codeTestPublish(t, s, empty)
	if er.Status != "complete_empty" || er.FilesIndexed != 0 || er.SkippedBinary != 2 || er.ManifestSHA256 != "19da7e37509c64a6184b89dc760b473b18550307ee8c15967e1e55d681681182" {
		t.Fatal(er)
	}
	hits, err := s.SearchCodeDocuments(ctx, p.LocalRepoID, "color", 10)
	if err != nil || len(hits) != 0 {
		t.Fatal(hits, err)
	}
	related, err := s.LatestCodeSnapshot(ctx, other)
	if err != nil || related.ID != otherID {
		t.Fatal(related, err)
	}
	codeTestPersisted(t, s, er)
}
func TestOrgCodeCorruptionRollsBack(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	old := codeTestMember("old.go", "package color\n")
	p = codeTestSeal(p, old)
	r := codeTestPublish(t, s, p, old)
	next := codeTestNext(p)
	rows := []orgcode.Member{codeTestMember("a.go", "package a"), codeTestMember("b.go", "package b")}
	next = codeTestSeal(next, rows...)
	tests := []struct {
		name  string
		alter func(*OrgCodePublication, []orgcode.Member) OrgCodeIterator
	}{
		{"duplicate", func(_ *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			return codeTestStream(rows[0], rows[0])
		}},
		{"missing", func(_ *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator { return codeTestStream(rows[0]) }},
		{"text", func(_ *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			rows[1].Text = "package x"
			return codeTestStream(rows...)
		}},
		{"oid", func(_ *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			rows[0].BlobOID = strings.Repeat("0", 40)
			return codeTestStream(rows...)
		}},
		{"size", func(_ *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			rows[0].ByteSize++
			return codeTestStream(rows...)
		}},
		{"digest", func(p *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			p.Manifest.Digest = strings.Repeat("5", 64)
			return codeTestStream(rows...)
		}},
		{"incomplete", func(p *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			p.Manifest.Complete = false
			return codeTestStream(rows...)
		}},
		{"same commit different tree", func(p *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			p.Manifest.Head.Commit = r.Commit
			return codeTestStream(rows...)
		}},
		{"same tree different manifest", func(p *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			p.Manifest.Head.Tree = r.Tree
			return codeTestStream(rows...)
		}},
		{"iterator failure", func(p *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			return func(ctx context.Context, fn func(orgcode.Member) error) error {
				_ = codeTestStream(rows...)(ctx, fn)
				return errors.New("cache interrupted")
			}
		}},
		{"swallowed callback error", func(p *OrgCodePublication, rows []orgcode.Member) OrgCodeIterator {
			return func(ctx context.Context, fn func(orgcode.Member) error) error {
				_ = codeTestStream(rows...)(ctx, fn)
				_ = fn(rows[0])
				return nil
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := next
			it := tc.alter(&n, append([]orgcode.Member(nil), rows...))
			if _, err := s.PublishOrgCodeManifest(context.Background(), n, it); err == nil {
				t.Fatal("invalid manifest accepted")
			}
			codeTestPersisted(t, s, r)
		})
	}
}
func TestOrgCodeAuthorityLossAfterStagingAndFinalCheck(t *testing.T) {
	s, p, grant := codeTestSetup(t)
	ctx := context.Background()
	old := codeTestMember("old.go", "old")
	p = codeTestSeal(p, old)
	r := codeTestPublish(t, s, p, old)
	newer := codeTestMember("new.go", "new")
	next := codeTestSeal(codeTestNext(p), newer)
	for _, tc := range []struct{ name, meta, grant string }{{"withdrawal", codeMeta, strings.Replace(grant, `"complete":true`, `"complete":false`, 1)}, {"generation changed", codeMeta, strings.Replace(grant, `"generation":"4"`, `"generation":"5"`, 1)}, {"owner ID changed", strings.Replace(codeMeta, `"id":99`, `"id":98`, 1), grant}, {"local node equivocation", strings.Replace(codeMeta, `"node_id":"R23"`, `"node_id":"other","node_id":"R23"`, 1), grant}, {"private", strings.Replace(codeMeta, `"private":false`, `"private":true`, 1), grant}, {"grant name rebound", codeMeta, strings.Replace(grant, `"full_name":"org/project"`, `"full_name":"org/other"`, 1)}} {
		t.Run(tc.name, func(t *testing.T) {
			it := func(c context.Context, fn func(orgcode.Member) error) error {
				if err := fn(newer); err != nil {
					return err
				}
				if _, err := s.DB().Exec(`UPDATE repositories SET raw_json=? WHERE id=?`, tc.meta, r.RepoID); err != nil {
					t.Fatal(err)
				}
				return s.SetAnalyticsState(c, "org_watch_public_v1:org", tc.grant)
			}
			if _, err := s.PublishOrgCodeManifest(ctx, next, it); err == nil {
				t.Fatal("published after authority loss")
			}
			codeTestPersisted(t, s, r)
			if _, err := s.DB().Exec(`UPDATE repositories SET raw_json=? WHERE id=?`, codeMeta, r.RepoID); err != nil {
				t.Fatal(err)
			}
			if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:org", grant); err != nil {
				t.Fatal(err)
			}
		})
	}
	// Use a fixture-only trigger on receipt publication to withdraw the grant in
	// the same transaction. Final read must reject and roll back even FTS/pruning.
	if _, err := s.DB().Exec(`CREATE TRIGGER fixture_withdraw AFTER UPDATE OF value ON analytics_collection_state WHEN NEW.name='org_code_manifest_v1:23' BEGIN UPDATE analytics_collection_state SET value='{}' WHERE name='org_watch_public_v1:org'; END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PublishOrgCodeManifest(ctx, next, codeTestStream(newer)); err == nil {
		t.Fatal("no final grant check")
	}
	codeTestPersisted(t, s, r)
	if _, err := s.DB().Exec(`DROP TRIGGER fixture_withdraw`); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"cancel", "expiry"} {
		t.Run(mode, func(t *testing.T) {
			bound, cancel := context.WithCancel(ctx)
			defer cancel()
			n := 0
			clock := func() time.Time {
				n++
				if n >= 5 {
					if mode == "cancel" {
						cancel()
					} else {
						return time.Now().Add(10 * time.Minute)
					}
				}
				return time.Now()
			}
			if _, err := s.publishOrgCodeManifest(bound, next, codeTestStream(newer), clock); err == nil {
				t.Fatal("late publication committed")
			}
			codeTestPersisted(t, s, r)
		})
	}
	hits, err := s.SearchCodeDocuments(ctx, r.RepoID, "old", 3)
	if err != nil || len(hits) != 1 || hits[0].Path != "old.go" {
		t.Fatal(hits, err)
	}
}

func TestOrgCodeLegacyRollbackCompatibility(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := context.Background()
	member := codeTestMember("legacy.go", "fixture legacy")
	p = codeTestSeal(p, member)
	snap := CodeSnapshot{RepoID: p.LocalRepoID, SourceRoot: "fixture", GitSHA: "legacy-head", WorktreeDirty: true, FileCount: 1, ByteCount: member.ByteSize, IndexedAt: p.SourceTime.Format(time.RFC3339Nano)}
	doc := CodeDocument{Path: member.Path, Language: member.Language, ContentHash: member.SHA256, Text: member.Text, ByteSize: member.ByteSize}
	id, err := s.ReplaceCodeSnapshot(ctx, snap, []CodeDocument{doc})
	if err != nil {
		t.Fatal(err)
	}
	omitted := member
	omitted.Text = ""
	if _, err = s.PublishOrgCodeManifest(ctx, p, codeTestStream(omitted)); err == nil {
		t.Fatal("reused dirty checkout without immutable blob")
	}
	raw, err := s.AnalyticsState(ctx, OrgCodeManifestPrefix+"23")
	if err != nil || raw != "" {
		t.Fatal("unexpected accepted coverage", raw, err)
	}
	previous, err := s.LatestCodeSnapshot(ctx, p.LocalRepoID)
	if err != nil || previous.ID != id || !previous.WorktreeDirty {
		t.Fatal(previous, err)
	}
	r := codeTestPublish(t, s, p, member)
	codeTestPersisted(t, s, r)
	legacyReader, err := s.SearchCodeDocuments(ctx, p.LocalRepoID, "fixture", 10)
	if err != nil || len(legacyReader) != 1 || legacyReader[0].GitSHA != p.Manifest.Head.Commit {
		t.Fatal(legacyReader, err)
	}
	// Rolling back the binary requires no DDL downgrade. The old writer neither
	// understands nor renews code coverage; readers must join its id to the receipt.
	rollback, err := s.ReplaceCodeSnapshot(ctx, snap, []CodeDocument{doc})
	if err != nil || rollback == r.SnapshotID {
		t.Fatal(rollback, err)
	}
	if _, err = s.PublishOrgCodeManifest(ctx, p, codeTestStream(member)); err == nil {
		t.Fatal("stale receipt blessed an unrelated snapshot")
	}
}
