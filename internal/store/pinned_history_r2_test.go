package store

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestPinnedHistoryRepositoryOccurrences(t *testing.T) {
	for _, start := range []string{"run insert", "ensure insert", "empty seed", "partial"} {
		t.Run(start, func(t *testing.T) {
			ctx := t.Context()
			s := openTestStore(t, ctx)
			defer s.Close()
			at := "2026-12-03T14:00:00Z"
			if _, err := s.EnableRecordEfficiency(ctx, at); err != nil {
				t.Fatal(err)
			}
			a := codeMeta
			b := strings.Replace(a, `"private":false`, `"private":false,"description":"changed"`, 1)
			r := Repository{Owner: "org", Name: "project", FullName: "org/project", GitHubRepoID: "23", UpdatedAt: at}
			var expected []string
			check := func() {
				t.Helper()
				rows, e := s.DB().Query(`SELECT evidence_sha256,observed_at FROM record_check_observations WHERE source_table='repositories' ORDER BY id`)
				if e != nil {
					t.Fatal(e)
				}
				defer rows.Close()
				n := 0
				for rows.Next() {
					var h, clock string
					if e = rows.Scan(&h, &clock); e != nil {
						t.Fatal(e)
					}
					if n >= len(expected) || clock != at || h != fmt.Sprintf("%x", sha256.Sum256([]byte(expected[n]))) {
						t.Fatalf("spurious or incorrect occurrence %d (%s %s), expected %d provider occurrences", n, h, clock, len(expected))
					}
					n++
				}
				if rows.Err() != nil || n != len(expected) {
					t.Fatal("occurrence count", n, expected, rows.Err())
				}
				var journal, latest int
				if e = s.DB().QueryRow(`select (select count(*) from record_check_observations where source_table='repository_checks'),(select count(*) from repository_checks)`).Scan(&journal, &latest); e != nil || journal != n || latest != min(n, 1) {
					t.Fatal("latest-check journal", journal, latest, n, e)
				}
			}
			write := func(raw string, record, seed bool, rollback bool) {
				t.Helper()
				r.RawJSON = raw
				abort := errors.New("deliberate item rollback")
				e := s.WithTx(ctx, func(tx *Store) error {
					_, e := tx.WritePinnedOrgHistoryRepo(ctx, r, "R23", 99, record, seed)
					if e == nil && rollback {
						return abort
					}
					return e
				})
				if rollback && !errors.Is(e, abort) || !rollback && e != nil {
					t.Fatal(e)
				}
				if record && !seed && !rollback {
					expected = append(expected, raw)
				}
				check()
			}
			switch start {
			case "run insert":
				write(a, true, false, false)
			case "ensure insert":
				write(a, false, false, false)
			case "empty seed":
				write(headBare, false, true, false)
			case "partial":
				raw := strings.TrimSuffix(headBare, "}") + `,"owner":{"id":99}}`
				if _, e := s.DB().Exec(`INSERT INTO repositories(owner,name,full_name,github_repo_id,raw_json,updated_at) VALUES('org','project','org/project','23',?,?)`, raw, at); e != nil {
					t.Fatal(e)
				}
			}
			write(a, true, false, false)
			write(b, false, false, true)
			write(b, false, false, false)
			write(b, false, false, false)
			write(b, true, false, false)
			write(a, true, false, false)
			write(a, true, false, false)
			write(headBare, false, true, false)
			// Test exact retained bytes, not just presence of a content hash.
			for _, raw := range expected {
				v, e := s.EvidenceRaw(ctx, fmt.Sprintf("%x", sha256.Sum256([]byte(raw))))
				if e != nil || string(v) != raw {
					t.Fatal("wrong retained evidence", e)
				}
			}
			var count int
			if e := s.DB().QueryRow(`select count(*) from repositories where json_type(raw_json,'$.owner.login') is null`).Scan(&count); e != nil || count != 1 {
				t.Fatal("receipt established authority", count, e)
			}
		})
	}
}
