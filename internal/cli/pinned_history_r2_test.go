package cli

import (
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
)

func TestPinnedHistoryOverlapRefusesAllWrites(t *testing.T) {
	// Each lone overlap would evade a first-match name lookup; the final case
	// has a valid exact row first and an ambiguous second row.
	for _, c := range []struct {
		kind, owner, name, full, id, raw string
		exact                            bool
	}{
		{"renamed-id", "org", "old", "org/old", "23", `{}`, false},
		{"node-only", "org", "other", "org/other", "88", `{"Node_ID":"R23"}`, false},
		{"raw-id", "org", "other", "org/other", "88", `{"id":3,"Id":23}`, false},
		{"raw-name", "org", "other", "org/other", "88", `{"Full_NAME":"ORG/PROJECT"}`, false},
		{"column-owner-name", "ORG", "PROJECT", "broken", "88", `{}`, false},
		{"case-duplicate-after-exact", "ORG", "PROJECT", "ORG/PROJECT", "88", `{}`, true},
	} {
		t.Run(c.kind, func(t *testing.T) {
			pin := gh.OrgRepository{ID: 23, NodeID: "R23", FullName: "org/project"}
			ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), pin), 99)
			s := sliceArchive(t, filepath.Join(t.TempDir(), "fixture.db"))
			defer s.Close()
			if _, e := s.EnableRecordEfficiency(ctx, sliceOld); e != nil {
				t.Fatal(e)
			}
			bare := `{"id":23,"node_id":"R23","full_name":"org/project","private":false,"visibility":"public"}`
			observed := bare[:len(bare)-1] + `,"owner":{"id":99,"type":"Organization","login":"org"}}`
			insert := func(owner, name, full, id, raw string) {
				if _, e := s.DB().Exec(`insert into repositories(owner,name,full_name,github_repo_id,raw_json,updated_at) values(?,?,?,?,?,'old')`, owner, name, full, id, raw); e != nil {
					t.Fatal(e)
				}
			}
			if c.exact {
				insert("org", "project", pin.FullName, "23", bare)
			}
			insert(c.owner, c.name, c.full, c.id, c.raw)
			// Persist pre-existing checkpoints to catch redating or replacement as well as insertions.
			for _, k := range []string{orgSliceKey(pin), "core_baseline_verified:" + pin.FullName} {
				if e := s.SetAnalyticsState(ctx, k, "old-state"); e != nil {
					t.Fatal(e)
				}
			}
			snap := func() string {
				var v string
				e := s.DB().QueryRow(`SELECT json_array((select json_group_array(json_array(id,owner,name,full_name,github_repo_id,raw_json,updated_at)) from repositories),(select count(*) from repository_checks),(select count(*) from record_check_observations),(select count(*) from record_evidence_blobs),(select count(*) from analytics_coverage),(select json_group_array(json_array(name,value,updated_at)) from analytics_collection_state))`).Scan(&v)
				if e != nil {
					t.Fatal(e)
				}
				return v
			}
			before := snap()
			for _, mode := range []string{"run", "item-retry", "empty-peer-final", "discovery-checkpoint"} {
				t.Run(mode, func(t *testing.T) {
					err := s.WithTx(ctx, func(tx *store.Store) error {
						switch mode {
						case "run", "item-retry":
							_, e := tx.WritePinnedOrgHistoryRepo(ctx, store.Repository{Owner: "org", Name: "project", FullName: pin.FullName, GitHubRepoID: "23", RawJSON: observed, UpdatedAt: sliceOld}, pin.NodeID, 99, mode == "run", false)
							return e
						default:
							p := orgNewSlice(pin, sliceOld)
							if mode == "empty-peer-final" {
								p.Lanes[0].End = true
								p.Lanes[1].Done = true
							}
							return p.advance(ctx, tx, 0)
						}
					})
					if err == nil || err.Error() != "verified repository owner binding differs from current native evidence" {
						t.Fatal("overlap not refused by native identity gate", mode, err)
					}
					if after := snap(); after != before {
						t.Fatal("advanced rows/checks/checkpoints", before, after)
					}
				})
			}
		})
	}
}
