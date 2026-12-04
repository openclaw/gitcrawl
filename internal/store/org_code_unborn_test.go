package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func codeTestUnborn(s *Store, p OrgCodePublication, at time.Time) error {
	h := p.Manifest.Head
	return s.PublishOrgCodeUnborn(context.Background(), p.OrgLogin, p.OrgID, p.LocalRepoID, h.RepoID, h.NodeID, h.FullName, at)
}
func codeTestState(t *testing.T, s *Store, key string) string {
	t.Helper()
	v, err := s.AnalyticsState(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func TestOrgCodeUnbornTransition(t *testing.T) {
	s, p, grant := codeTestSetup(t)
	ctx := context.Background()
	old := codeTestMember("old.go", "package stale")
	p = codeTestSeal(p, old)
	receipt := codeTestPublish(t, s, p, old)
	other, err := s.UpsertRepository(ctx, Repository{Owner: "others", Name: "project", FullName: "others/project", RawJSON: "{}"})
	if err != nil {
		t.Fatal(err)
	}
	otherSnap, err := s.ReplaceCodeSnapshot(ctx, CodeSnapshot{RepoID: other, GitSHA: "legacy", FileCount: 1}, []CodeDocument{{Path: "other.go", Text: "untouched"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{p.SourceTime, p.SourceTime.Add(-time.Second)} {
		if err := codeTestUnborn(s, p, at); err == nil {
			t.Fatal("stale/conflicting empty observation replaced accepted head")
		}
	}
	codeTestPersisted(t, s, receipt)
	at := p.SourceTime.Add(time.Second)
	if err = codeTestUnborn(s, p, at); err != nil {
		t.Fatal(err)
	}
	key := OrgCodeUnbornPrefix + "23"
	if raw := codeTestState(t, s, OrgCodeManifestPrefix+"23"); raw != "" {
		t.Fatal("manifest still current")
	}
	marker := codeTestState(t, s, key)
	var u OrgCodeUnborn
	if err = json.Unmarshal([]byte(marker), &u); err != nil {
		t.Fatal(err)
	}
	expected := unbornFor(receipt)
	expected.SourceTime = at.UTC().Format(time.RFC3339Nano)
	if u != expected {
		t.Fatalf("unborn receipt: %+v", u)
	}
	if _, err = s.LatestCodeSnapshot(ctx, p.LocalRepoID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("snapshot after unborn: %v", err)
	}
	if hits, err := s.SearchCodeDocuments(ctx, p.LocalRepoID, "stale", 10); err != nil || len(hits) != 0 {
		t.Fatal(hits, err)
	}
	var docs, fts int
	if err = s.DB().QueryRow(`SELECT (SELECT COUNT(*) FROM code_documents WHERE repo_id=?),(SELECT COUNT(*) FROM code_documents_fts WHERE code_documents_fts MATCH 'stale')`, p.LocalRepoID).Scan(&docs, &fts); err != nil || docs != 0 || fts != 0 {
		t.Fatal(docs, fts, err)
	}
	if snap, err := s.LatestCodeSnapshot(ctx, other); err != nil || snap.ID != otherSnap {
		t.Fatal(snap, err)
	}
	if hits, err := s.SearchCodeDocuments(ctx, other, "untouched", 10); err != nil || len(hits) != 1 {
		t.Fatal(hits, err)
	}
	if err = codeTestUnborn(s, p, at); err != nil || codeTestState(t, s, key) != marker {
		t.Fatal("idempotent repeat", err)
	}
	later := at.Add(time.Second)
	if err = codeTestUnborn(s, p, later); err != nil {
		t.Fatal(err)
	}
	newest := codeTestState(t, s, key)
	if newest == marker {
		t.Fatal("later empty observation did not advance")
	}
	if err = codeTestUnborn(s, p, at); err == nil || codeTestState(t, s, key) != newest {
		t.Fatal("stale empty overwrote later observation")
	}
	next := codeTestNext(p)
	for _, at := range []time.Time{at, later} {
		next.SourceTime = at
		if _, err = s.PublishOrgCodeManifest(ctx, next, codeTestStream(old)); err == nil || codeTestState(t, s, key) != newest {
			t.Fatal("out-of-order manifest overwrote empty observation")
		}
	}
	next.SourceTime = later.Add(time.Second)
	nr := codeTestPublish(t, s, next, old)
	codeTestPersisted(t, s, nr)
	if codeTestState(t, s, key) != "" {
		t.Fatal("new head left obsolete unborn marker")
	}
	if err = codeTestUnborn(s, p, later); err == nil {
		t.Fatal("stale empty replaced repopulated head")
	}
	codeTestPersisted(t, s, nr)
	if codeTestState(t, s, "org_watch_public_v1:org") != grant {
		t.Fatal("grant was modified")
	}
}

func TestOrgCodeUnbornAuthorityAndRollback(t *testing.T) {
	s, p, grant := codeTestSetup(t)
	ctx := context.Background()
	old := codeTestMember("old.go", "package retained")
	p = codeTestSeal(p, old)
	r := codeTestPublish(t, s, p, old)
	at := p.SourceTime.Add(time.Second)
	for _, tc := range []struct{ name, grant, meta string }{{"withdrawn", strings.Replace(grant, `"complete":true`, `"complete":false`, 1), codeMeta}, {"contradictory owner", grant, strings.Replace(codeMeta, `"id":99`, `"id":98`, 1)}} {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:org", tc.grant); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DB().Exec(`UPDATE repositories SET raw_json=? WHERE id=?`, tc.meta, r.RepoID); err != nil {
				t.Fatal(err)
			}
			if err := codeTestUnborn(s, p, at); err == nil {
				t.Fatal("accepted without authority")
			}
			codeTestPersisted(t, s, r)
			if codeTestState(t, s, OrgCodeUnbornPrefix+"23") != "" {
				t.Fatal("denied observation became visible")
			}
		})
	}
	if _, err := s.DB().Exec(`UPDATE repositories SET raw_json=? WHERE id=?`, codeMeta, r.RepoID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`CREATE TRIGGER fixture_unborn_regrant AFTER INSERT ON analytics_collection_state WHEN NEW.name='org_code_unborn_v1:23' BEGIN UPDATE analytics_collection_state SET value=json_set(value,'$.generation','5') WHERE name='org_watch_public_v1:org'; END`); err != nil {
		t.Fatal(err)
	}
	if err := codeTestUnborn(s, p, at); err == nil {
		t.Fatal("generation change during transaction committed")
	}
	codeTestPersisted(t, s, r)
	if codeTestState(t, s, "org_watch_public_v1:org") != grant || codeTestState(t, s, OrgCodeUnbornPrefix+"23") != "" {
		t.Fatal("rollback incomplete")
	}
	if hits, err := s.SearchCodeDocuments(ctx, r.RepoID, "retained", 1); err != nil || len(hits) != 1 {
		t.Fatal(hits, err)
	}
}

func TestOrgCodeUnbornRejectsMalformedPrior(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := context.Background()
	old := codeTestMember("old.go", "retained")
	p = codeTestSeal(p, old)
	r := codeTestPublish(t, s, p, old)
	at := p.SourceTime.Add(time.Second)
	key := OrgCodeManifestPrefix + "23"
	original := codeTestState(t, s, key)
	for _, value := range []string{"", "{}", strings.Replace(original, `"files_indexed":1`, `"files_indexed":null`, 1), strings.Replace(original, `"complete"`, `"unborn"`, 1), strings.Replace(original, `"github_repo_id":"23"`, `"github_repo_id":"24"`, 1)} {
		if err := s.SetAnalyticsState(ctx, key, value); err != nil {
			t.Fatal(err)
		}
		if err := codeTestUnborn(s, p, at); err == nil {
			t.Fatal("malformed manifest discarded")
		}
		if codeTestState(t, s, key) != value {
			t.Fatal("malformed receipt mutated")
		}
		if snap, err := s.LatestCodeSnapshot(ctx, p.LocalRepoID); err != nil || snap.ID != r.SnapshotID {
			t.Fatal(snap, err)
		}
	}
	if err := s.SetAnalyticsState(ctx, key, original); err != nil {
		t.Fatal(err)
	}
	if err := codeTestUnborn(s, p, at); err != nil {
		t.Fatal(err)
	}
	key = OrgCodeUnbornPrefix + "23"
	original = codeTestState(t, s, key)
	for _, value := range []string{"", "null", strings.Replace(original, `"source_time":`, `"SOURCE_TIME":"bad","source_time":`, 1), strings.Replace(original, `"node_id":"R23"`, `"node_id":"other"`, 1)} {
		if err := s.SetAnalyticsState(ctx, key, value); err != nil {
			t.Fatal(err)
		}
		if err := codeTestUnborn(s, p, at.Add(time.Second)); err == nil {
			t.Fatal("malformed unborn accepted")
		}
		if codeTestState(t, s, key) != value {
			t.Fatal("malformed observation mutated")
		}
	}
}
