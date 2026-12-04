package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

const headBare = `{"id":23,"node_id":"R23","full_name":"org/project","private":false,"visibility":"public"}`

func headBind(s *Store, t *testing.T, at time.Time) (int64, error) {
	t.Helper()
	return s.BindOrgCodeHeadOwner(t.Context(), "org", "99", "23", "R23", "org/project", at)
}
func headSetRaw(t *testing.T, s *Store, id int64, raw string) {
	t.Helper()
	if _, err := s.DB().Exec(`UPDATE repositories SET raw_json=?,updated_at='history-clock' WHERE id=?`, raw, id); err != nil {
		t.Fatal(err)
	}
}

func TestOrgCodeHeadOwnerPreservesHistoryAndBareOverwrite(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := t.Context()
	history := strings.TrimSuffix(headBare, "}") + `,"description":"history","_graphql":{"nodes":[1,9007199254740999]},"owner":{"type":"Organization","avatar_url":"example"}}`
	for _, raw := range []string{history, strings.Replace(history, `,"visibility":"public"`, "", 1), headBare} {
		headSetRaw(t, s, p.LocalRepoID, raw)
		id, err := headBind(s, t, time.Now())
		if err != nil || id != p.LocalRepoID {
			t.Fatal(id, err)
		}
		repo, err := s.RepositoryByFullName(ctx, "org/project")
		if err != nil || repo.UpdatedAt != "history-clock" {
			t.Fatal(repo, err)
		}
		decode := func(raw string) map[string]any {
			d := json.NewDecoder(strings.NewReader(raw))
			d.UseNumber()
			var v map[string]any
			if err := d.Decode(&v); err != nil {
				t.Fatal(err)
			}
			return v
		}
		want := decode(raw)
		want["visibility"] = "public"
		owner, ok := want["owner"].(map[string]any)
		if !ok {
			owner = map[string]any{}
			want["owner"] = owner
		}
		owner["id"] = json.Number("99")
		owner["login"] = "org"
		owner["type"] = "Organization"
		if got := decode(repo.RawJSON); !reflect.DeepEqual(got, want) {
			t.Fatalf("updated %v; want %v", got, want)
		}
		// Fail any attempt to rewrite an already exact or richer binding.
		if _, err = s.DB().Exec(`CREATE TRIGGER head_no_update BEFORE UPDATE ON repositories BEGIN SELECT RAISE(ABORT,'spurious metadata update'); END`); err != nil {
			t.Fatal(err)
		}
		if id, err = headBind(s, t, time.Now()); err != nil || id != p.LocalRepoID {
			t.Fatal(id, err)
		}
		if _, err = s.DB().Exec(`DROP TRIGGER head_no_update`); err != nil {
			t.Fatal(err)
		}
	}
}
func TestOrgCodeHeadOwnerMissingRow(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := t.Context()
	if _, err := s.DB().Exec(`DELETE FROM repositories WHERE id=?`, p.LocalRepoID); err != nil {
		t.Fatal(err)
	}
	id, err := headBind(s, t, time.Now())
	if err != nil || id <= 0 {
		t.Fatal(id, err)
	}
	repo, err := s.RepositoryByFullName(ctx, "org/project")
	if err != nil || repo.ID != id || repo.GitHubRepoID != "23" || repo.Owner != "org" || repo.Name != "project" {
		t.Fatal(repo, err)
	}
	if _, err = s.LatestCodeSnapshot(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("unexpected publication", err)
	}
}
func TestOrgCodeHeadOwnerDeniesContradiction(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := t.Context()
	for _, tc := range []struct{ field, wrong string }{
		{`"node_id":"R23"`, `"node_id":"NO"`}, {`"id":23`, `"id":22`}, {`"id":99`, `"id":100`}, {`"login":"org"`, `"login":"else"`}, {`"type":"Organization"`, `"type":"User"`}, {`"private":false`, `"private":true`}, {`"public"`, `"internal"`}, {`"login":"org"`, `"Login":"org"`}, {`"id":99`, `"id":null`}, {`"private":false`, `"private":true,"private":false`}, {`"id":99`, `"id":77,"ID":99`}, {`"owner":{`, `"Owner":{`}, {`"owner":{`, `"owner":null,"other":{`},
	} {
		t.Run(tc.wrong, func(t *testing.T) {
			raw := strings.Replace(codeMeta, tc.field, tc.wrong, 1)
			headSetRaw(t, s, p.LocalRepoID, raw)
			if id, err := headBind(s, t, time.Now()); err == nil || id != 0 {
				t.Fatal(id, err)
			}
			after, err := s.RepositoryByFullName(ctx, "org/project")
			if err != nil || after.RawJSON != raw {
				t.Fatal(after, err)
			}
		})
	}
}
func TestOrgCodeHeadOwnerDeniesGrantAndRowCollisions(t *testing.T) {
	s, p, grant := codeTestSetup(t)
	ctx := t.Context()
	headSetRaw(t, s, p.LocalRepoID, headBare)
	var g orgCodeGrant
	if err := json.Unmarshal([]byte(grant), &g); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"withdrawn", "expired", "duplicate grant", "wrong organization", "private grant", "stale observation", "future observation", "collision"} {
		t.Run(mode, func(t *testing.T) {
			v := g
			v.Repositories = append(g.Repositories[:0:0], g.Repositories...)
			observed := time.Now()
			switch mode {
			case "withdrawn":
				v.Complete = false
				v.Repositories = nil
			case "expired":
				v.Observed = observed.Add(-6 * time.Minute).Format(time.RFC3339Nano)
				v.Expires = observed.Add(-time.Minute).Format(time.RFC3339Nano)
			case "duplicate grant":
				v.Repositories = append(v.Repositories, v.Repositories[0])
			case "wrong organization":
				v.OrgID = "98"
			case "private grant":
				v.Repositories[0].Visibility = "private"
			case "stale observation":
				observed = observed.Add(-time.Minute)
			case "future observation":
				observed = observed.Add(time.Minute)
			case "collision":
				_, err := s.UpsertRepository(ctx, Repository{Owner: "else", Name: "other", FullName: "else/other", GitHubRepoID: "24", RawJSON: `{"id":24,"node_id":"different","node_id":"R23"}`})
				if err != nil {
					t.Fatal(err)
				}
			}
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.SetAnalyticsState(ctx, "org_watch_public_v1:org", string(raw)); err != nil {
				t.Fatal(err)
			}
			if id, err := headBind(s, t, observed); err == nil || id != 0 {
				t.Fatal(id, err)
			}
			repo, err := s.RepositoryByFullName(ctx, "org/project")
			if err != nil || repo.RawJSON != headBare {
				t.Fatal(repo, err)
			}
		})
	}
}
func TestOrgCodeHeadOwnerRollsBackGrantReplacement(t *testing.T) {
	s, p, grant := codeTestSetup(t)
	headSetRaw(t, s, p.LocalRepoID, headBare)
	if _, err := s.DB().Exec(`CREATE TRIGGER head_generation AFTER UPDATE ON repositories BEGIN UPDATE analytics_collection_state SET value=json_set(value,'$.generation','5') WHERE name='org_watch_public_v1:org'; END`); err != nil {
		t.Fatal(err)
	}
	if id, err := headBind(s, t, time.Now()); err == nil || id != 0 {
		t.Fatal(id, err)
	}
	repo, err := s.RepositoryByFullName(t.Context(), "org/project")
	if err != nil || repo.RawJSON != headBare {
		t.Fatal(repo, err)
	}
	after, err := s.AnalyticsState(t.Context(), "org_watch_public_v1:org")
	if err != nil || after != grant {
		t.Fatal("grant changed", err)
	}
}
