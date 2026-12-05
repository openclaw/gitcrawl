package store

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPinnedHistoryConflictAndNoNewAuthority(t *testing.T) {
	s, p, g := codeTestSetup(t)
	ctx := t.Context()
	_, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano))
	if e != nil {
		t.Fatal(e)
	}
	row := Repository{Owner: "org", Name: "project", FullName: "org/project", GitHubRepoID: "23", RawJSON: codeMeta, UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	write := func(in Repository, seed bool) error {
		return s.WithTx(ctx, func(tx *Store) error { _, e := tx.WritePinnedOrgHistoryRepo(ctx, in, "R23", 99, true, seed); return e })
	}
	get := func() string {
		v, e := s.RepositoryByFullName(ctx, row.FullName)
		if e != nil {
			t.Fatal(e)
		}
		return v.RawJSON
	}
	for _, bad := range []string{`{`, strings.Replace(codeMeta, `"id":99`, `"id":77`, 1), strings.Replace(codeMeta, `"private":false`, `"private":true`, 1), strings.Replace(codeMeta, `"full_name":"org/`, `"full_name":"other/`, 1), strings.Replace(codeMeta, `"id":23`, `"id":24`, 1), strings.Replace(codeMeta, `"R23"`, `"R24"`, 1), strings.Replace(codeMeta, `"id":99`, `"id":null`, 1), strings.Replace(codeMeta, `"owner":{`, `"Owner":{},"owner":{`, 1)} {
		headSetRaw(t, s, p.LocalRepoID, bad)
		if write(row, false) == nil || get() != bad {
			t.Fatal("laundered existing conflict", bad)
		}
		seed := row
		seed.RawJSON = headBare
		if write(seed, true) == nil || get() != bad {
			t.Fatal("seed laundered conflict")
		}
		headSetRaw(t, s, p.LocalRepoID, codeMeta)
		wrong := row
		wrong.RawJSON = bad
		if write(wrong, false) == nil || get() != codeMeta {
			t.Fatal("accepted projected conflict", bad)
		}
	}
	for _, start := range []string{headBare, strings.TrimSuffix(headBare, "}") + `,"owner":{"id":99}}`} {
		headSetRaw(t, s, p.LocalRepoID, start)
		if e = write(row, false); e != nil {
			t.Fatal(e)
		}
		var v struct{ Owner map[string]any }
		if e = json.Unmarshal([]byte(get()), &v); e != nil || v.Owner["type"] != nil || v.Owner["login"] != nil || (strings.Contains(start, `"owner"`) != (v.Owner["id"] != nil)) {
			t.Fatal("invented or lost partial evidence", get(), e)
		}
	}
	headSetRaw(t, s, p.LocalRepoID, headBare)
	if _, e = headBind(s, t, time.Now()); e != nil {
		t.Fatal(e)
	}
	if e = s.SetAnalyticsState(ctx, "org_watch_public_v1:org", strings.Replace(g, `"complete":true`, `"complete":false`, 1)); e != nil {
		t.Fatal(e)
	}
	if e = write(row, false); e != nil {
		t.Fatal(e)
	}
	if _, e = s.PublishOrgCodeManifest(ctx, codeTestSeal(p), codeTestStream()); e == nil {
		t.Fatal("history substituted for withdrawn grant")
	}
	if v, _ := s.AnalyticsState(ctx, OrgCodeManifestPrefix+"23"); v != "" {
		t.Fatal("history issued manifest")
	}
}
func TestPinnedHistoryHeadWriterOrdering(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := t.Context()
	row := Repository{Owner: "org", Name: "project", FullName: "org/project", GitHubRepoID: "23", RawJSON: codeMeta, UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	headSetRaw(t, s, p.LocalRepoID, headBare)
	held := make(chan struct{})
	release := make(chan struct{})
	history := make(chan error, 1)
	go func() {
		history <- s.WithTx(ctx, func(tx *Store) error {
			_, e := tx.WritePinnedOrgHistoryRepo(ctx, row, "R23", 99, true, false)
			if e != nil {
				return e
			}
			close(held)
			<-release
			return nil
		})
	}()
	select {
	case <-held:
	case e := <-history:
		t.Fatal(e)
	case <-time.After(4 * time.Second):
		t.Fatal("history not staged")
	}
	head := make(chan error, 1)
	starting := make(chan struct{})
	go func() {
		close(starting)
		_, e := s.BindOrgCodeHeadOwner(ctx, "org", "99", "23", "R23", "org/project", time.Now())
		head <- e
	}()
	<-starting
	close(release)
	if e := <-history; e != nil {
		t.Fatal(e)
	}
	if e := <-head; e != nil {
		t.Fatal(e)
	} // Then the opposite order, with the same older batch in a later per-item transaction.
	if e := s.WithTx(ctx, func(tx *Store) error {
		_, e := tx.WritePinnedOrgHistoryRepo(ctx, row, "R23", 99, false, false)
		return e
	}); e != nil {
		t.Fatal(e)
	}
	var n int
	e := s.DB().QueryRow(`SELECT count(*) FROM repositories WHERE id=? AND json_extract(raw_json,'$.owner.id')=99 AND json_extract(raw_json,'$.owner.type')='Organization'`, p.LocalRepoID).Scan(&n)
	if e != nil || n != 1 {
		t.Fatal(fmt.Sprint(n), e)
	}
}
