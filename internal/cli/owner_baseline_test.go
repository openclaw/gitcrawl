package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/syncer"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Same test runs unchanged against sealed and candidate overlay. Only serve
// fields actually requested. No provider, credential or network connection.
func TestOwnerRetentionEndToEnd(t *testing.T) {
	for _, name := range []string{"openclaw", "AXorcist"} {
		t.Run(name, func(t *testing.T) {
			id := int64(1103012935)
			if name != "openclaw" {
				id = 17
			}
			full := "openclaw/" + name
			r := gh.OrgRepository{ID: id, NodeID: "R_17", FullName: full}
			ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), r), 99)
			s := sliceArchive(t, filepath.Join(t.TempDir(), "a.db"))
			defer s.Close()
			_, e := s.EnableRecordEfficiency(ctx, sliceOld)
			if e != nil {
				t.Fatal(e)
			}
			at := time.Now().UTC()
			g := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_id":"99","org_login":"openclaw","generation":"4","observed_at":%q,"expires_at":%q,"repositories":[{"github_repo_id":"%d","node_id":"R_17","full_name":%q,"visibility":"public","membership":"public_org"}]}`, at.Add(-time.Second).Format(time.RFC3339Nano), at.Add(time.Minute).Format(time.RFC3339Nano), id, full)
			if e = s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", g); e != nil {
				t.Fatal(e)
			}
			f := &sliceFixture{t: t}
			transport := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
				var query string
				if req.Body != nil {
					b, _ := io.ReadAll(req.Body)
					req.Body = io.NopCloser(bytes.NewReader(b))
					query = string(b)
				}
				path := req.URL.Path
				if path == "/repos/"+full {
					req.URL.Path = "/repos/example/project"
				}
				resp, e := f.RoundTrip(req)
				if e != nil {
					return nil, e
				}
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				raw := strings.ReplaceAll(string(b), "example/project", full)
				raw = strings.ReplaceAll(raw, `"databaseId":17`, `"databaseId":`+strconv.FormatInt(id, 10))
				var m map[string]any
				if e = json.Unmarshal([]byte(raw), &m); e != nil {
					t.Fatal(e)
				}
				if strings.HasPrefix(path, "/repos/") {
					m["id"] = id
					m["owner"] = map[string]any{"id": 99, "login": "openclaw", "type": "Organization"}
				}
				if strings.Contains(query, "issueOrPullRequest") && f.updated {
					m["data"].(map[string]any)["repository"].(map[string]any)["description"] = "new description"
				}
				if strings.Contains(query, "owner {__typename login ... on Organization {databaseId}}") {
					m["data"].(map[string]any)["repository"].(map[string]any)["owner"] = map[string]any{"databaseId": 99, "login": "openclaw", "__typename": "Organization"}
				}
				b, _ = json.Marshal(m)
				resp.Body = io.NopCloser(bytes.NewReader(b))
				return resp, nil
			})
			c := gh.New(gh.Options{HTTPClient: &http.Client{Transport: transport}, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }})
			write := func() {
				t.Helper()
				if name == "openclaw" {
					_, e = syncer.New(c, s).Sync(ctx, syncer.Options{Owner: "openclaw", Repo: name, GraphQLHistory: true, State: "all", Numbers: []int{1}, IncludeComments: true, IncludePRMetadata: true})
				} else {
					e = orgHydrate(ctx, s, c, r, "openclaw", name, 0, []int{1})
				}
				if e != nil {
					t.Fatal(e)
				}
			}
			write()
			if sliceCount(t, s, `select count(*) from repositories where json_type(raw_json,'$.owner') is not null`) != 0 {
				t.Fatal("history established an unbound owner")
			}
			prior, e := s.BindOrgCodeHeadOwner(ctx, "openclaw", "99", strconv.FormatInt(id, 10), r.NodeID, r.FullName, time.Now())
			if e != nil {
				t.Fatal(e)
			}
			f.updated = true
			write()
			repo, e := s.RepositoryByFullName(ctx, full)
			if e != nil || repo.ID != prior {
				t.Fatal(repo, e)
			}
			if sliceCount(t, s, `select count(*) from repositories where json_extract(raw_json,'$.owner.id')=99 and json_extract(raw_json,'$.owner.type')='Organization' and json_extract(raw_json,'$.owner.login')='openclaw' and json_extract(raw_json,'$._gitcrawl_source')='graphql'`) != 1 {
				t.Fatal("ordinary history erased authenticated head owner")
			}
			if sliceCount(t, s, `select count(*) from repositories where json_extract(raw_json,'$.description')='new description' and json_extract(raw_json,'$._graphql.description')='new description'`) != 1 {
				t.Fatal("unrelated repository metadata stopped advancing")
			}
			if sliceCount(t, s, `select count(*) from threads where body='edited'`) != 1 {
				t.Fatal("history stopped advancing")
			}
			for _, table := range []string{"repositories", "repository_checks"} {
				if got := sliceCount(t, s, `select count(*) from record_check_observations where source_table='`+table+`'`); got != 2 {
					t.Fatalf("%s observations=%d; want one per sync", table, got)
				}
			}
			if name != "openclaw" {
				p := orgNewSlice(r, time.Now().UTC().Format(time.RFC3339Nano))
				p.Lanes[0].End = true
				p.Lanes[1].Done = true
				if e = s.WithTx(ctx, func(tx *store.Store) error { return p.advance(ctx, tx, 0) }); e != nil {
					t.Fatal(e)
				}
				if p.Through == "" {
					t.Fatal("empty checkpoint was not finalized")
				}
				after, e := s.RepositoryByFullName(ctx, full)
				if e != nil || after.RawJSON != repo.RawJSON || after.UpdatedAt != repo.UpdatedAt {
					t.Fatal("empty checkpoint changed existing evidence", e)
				}
			}
		})
	}
}
