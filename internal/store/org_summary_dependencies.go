package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

type summaryJournalCursor struct {
	WholeRevisionEnabled bool
	Admitted             map[int64]bool
	Cookie               int64
	Epoch                string
	Generation, Through  int64
	RepairAfter          string
	Repair               bool

	RepairAgain bool
}
type summaryWaitRecord struct {
	Repo, Thread, Blob int64
	Number             int
	Version            string
}

func summaryBlobWaitKey(w summaryWaitRecord) string {
	return fmt.Sprintf("org_native_summary_blob_v1:%d:%d:%020d", w.Blob, w.Repo, w.Number)
}
func (s *Store) summaryWaitState(ctx context.Context, p OrgSummaryProfile, j OrgSummaryJob, waiting bool) error {
	key := summaryNumKey("org_native_summary_wait_v1:", p.Policy.RepoID, j.Number)
	old, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return e
	}
	if old != "" {
		var prior summaryWaitRecord
		if json.Unmarshal([]byte(old), &prior) != nil {
			return errors.New("invalid native summary waiting record")
		}
		if prior.Blob > 0 {
			if _, e = s.q().ExecContext(ctx, "delete from analytics_collection_state where name=?", summaryBlobWaitKey(prior)); e != nil {
				return e
			}
		}
	}
	if !waiting {
		_, e = s.q().ExecContext(ctx, "delete from analytics_collection_state where name=?", key)
		return e
	}
	wait := summaryWaitRecord{Repo: p.Policy.RepoID, Number: j.Number, Version: j.Version}
	e = s.q().QueryRowContext(ctx, `select t.id,coalesce((select r.raw_json_blob_id from thread_revisions r where r.thread_id=t.id order by `+s.latestThreadRevisionConsumerOrder(ctx, "r", "t")+` limit 1),0) from threads t where repo_id=? and number=?`, wait.Repo, wait.Number).Scan(&wait.Thread, &wait.Blob)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	data, _ := json.Marshal(wait)
	if e = s.SetAnalyticsState(ctx, key, string(data)); e != nil {
		return e
	}
	if wait.Blob > 0 {
		return s.SetAnalyticsState(ctx, summaryBlobWaitKey(wait), string(data))
	}
	return nil
}
func (s *Store) enqueueSummaryDependency(ctx context.Context, rid int64, n int, version string) error {
	if rid <= 0 || n <= 0 {
		return nil
	}
	_, e := s.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at) select ?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now') where exists(select 1 from analytics_collection_state where name=?) on conflict(name)do update set value=excluded.value,updated_at=excluded.updated_at`, summaryNumKey(summaryJobPrefix, rid, n), version, inboxKey("p", rid))
	return e
}

// Native v4 separately journals PR detail families and blob repairs. Consume
// the real keyed events in bounded primary-key intervals without touching file
// payloads. The repo inbox remains authoritative for ordinary thread changes.
func (s *Store) AdvanceOrgSummaryDependencies(ctx context.Context, epoch string, generation int64, admitted map[int64]bool) error {
	const key = "org_native_summary_dependencies_v1"
	return s.WithTx(ctx, func(tx *Store) error {
		if e := tx.CheckInboxJournal(ctx, epoch, generation); e != nil {
			return e
		}
		var high, lo, latest int64
		if e := tx.q().QueryRowContext(ctx, `select (select value from change_contract_sequence),coalesce((select min(seq) from change_contract_log),0),coalesce((select max(last_seq) from change_contract_tables where table_id in(4,5,11,12,13,14,16)),0)`).Scan(&high, &lo, &latest); e != nil {
			return e
		}
		raw, e := tx.AnalyticsState(ctx, key)
		if e != nil {
			return e
		}
		var c summaryJournalCursor
		if raw != "" && orgCodeDecode(raw, &c) != nil {
			return errors.New("invalid native summary dependency cursor")
		}
		version, e := checkedChangeContractVersion(ctx, tx.q())
		if e != nil || version != ChangeContractVersionHistory {
			return errors.New("native summary dependency publication requires v4")
		}
		cookie, e := tx.inboxCookie(ctx)
		if e != nil {
			return e
		}
		if raw == "" || c.Cookie != cookie {
			for _, spec := range changeContractSpecsForVersion(version) {
				switch spec.id {
				case 4, 5, 11, 12, 13, 14, 16:
					if spec.mode != ChangeContractModeRows {
						return errors.New("native summary dependency key mode differs")
					}
					registered, e := mirrorContractTableCurrent(ctx, tx.q(), spec)
					if e != nil || !registered {
						return errors.New("native summary dependency catalog is unqualified")
					}
					armed, e := changeContractTableArmed(ctx, tx.q(), spec.name)
					if e != nil || !armed {
						return errors.New("native summary dependency trigger differs")
					}
				}
			}
		}
		needsRecheck := raw != "" && !c.WholeRevisionEnabled
		if raw != "" {
			if c.Cookie != cookie {
				needsRecheck = true
			}
			for id := range admitted {
				if !c.Admitted[id] {
					needsRecheck = true
					break
				}
			}
		}
		if raw == "" || c.Epoch != epoch || c.Generation != generation || c.Through > high {
			c = summaryJournalCursor{Epoch: epoch, Generation: generation, Through: high, Repair: raw != ""}
		}
		c.WholeRevisionEnabled = true
		c.Cookie = cookie
		c.Admitted = admitted
		if needsRecheck {
			if c.Repair {
				c.RepairAgain = true
			}
			c.Repair = true
		}
		if c.Through < lo-1 && latest > c.Through {
			c.Repair = true
			c.RepairAfter = ""
			c.Through = lo - 1
		}
		if c.Through >= latest {
			c.Through = high
		} else {
			end := min(c.Through+4096, high)
			rows, e := tx.q().QueryContext(ctx, `select seq,table_id,row_key from change_contract_log where seq>? and seq<=? and table_id in(4,5,11,12,13,14,16) order by seq limit 64`, c.Through, end)
			if e != nil {
				return e
			}
			type event struct {
				seq, id int64
				key     string
			}
			var events []event
			for rows.Next() {
				var v event
				if e = rows.Scan(&v.seq, &v.id, &v.key); e != nil {
					rows.Close()
					return e
				}
				events = append(events, v)
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return e
			}
			for _, v := range events {
				version := "v4/" + epoch + "/" + strconv.FormatInt(v.seq, 10)
				var tid int64
				switch v.id {
				case 5, 12, 13:
					var parts []json.RawMessage
					if json.Unmarshal([]byte(v.key), &parts) != nil || len(parts) != 2 || json.Unmarshal(parts[0], &tid) != nil {
						return errors.New("invalid PR child journal key")
					}
				case 11:
					if e = json.Unmarshal([]byte(v.key), &tid); e != nil {
						return e
					}
				case 14:
					var id int64
					if e = json.Unmarshal([]byte(v.key), &id); e != nil {
						return e
					}
					e = tx.q().QueryRowContext(ctx, "select thread_id from pull_request_checks where id=?", id).Scan(&tid)
					if errors.Is(e, sql.ErrNoRows) {
						if c.Repair {
							c.RepairAgain = true
						}
						c.Repair = true
					} else if e != nil {
						return e
					}
				case 16:
					var parts []json.RawMessage
					var rid int64
					if json.Unmarshal([]byte(v.key), &parts) != nil || len(parts) != 2 || json.Unmarshal(parts[0], &rid) != nil {
						return errors.New("invalid source workflow journal key")
					}
					// Workflow deletions may no longer have a head row. Reactivate just the
					// waiting conversations for this repository; every payload is revalidated.
					if excess, err := tx.wakeSummaryWaitRange(ctx, admitted, fmt.Sprintf("org_native_summary_wait_v1:%d:*", rid), version); err != nil {
						return err
					} else if excess {
						if c.Repair {
							c.RepairAgain = true
						}
						c.Repair = true
					}
				case 4:
					var blob int64
					if e = json.Unmarshal([]byte(v.key), &blob); e != nil {
						return e
					}
					if excess, err := tx.wakeSummaryWaitRange(ctx, admitted, fmt.Sprintf("org_native_summary_blob_v1:%d:*", blob), version); err != nil {
						return err
					} else if excess {
						if c.Repair {
							c.RepairAgain = true
						}
						c.Repair = true
					}
				}
				if tid > 0 {
					var rid int64
					var n int
					e = tx.q().QueryRowContext(ctx, "select repo_id,number from threads where id=?", tid).Scan(&rid, &n)
					if e == nil {
						if !admitted[rid] {
							c.Through = v.seq
							continue
						}
						if e = tx.enqueueSummaryDependency(ctx, rid, n, version); e != nil {
							return e
						}
					} else if !errors.Is(e, sql.ErrNoRows) {
						return e
					}
				}
				c.Through = v.seq
			}
			if len(events) < 64 {
				c.Through = end
			}
		}
		if c.Repair {
			rows, e := tx.q().QueryContext(ctx, `select name,value from analytics_collection_state where name glob 'org_native_summary_wait_v1:*' and name>? order by name limit 64`, c.RepairAfter)
			if e != nil {
				return e
			}
			type item struct {
				k string
				w summaryWaitRecord
			}
			var batch []item
			for rows.Next() {
				var k, b string
				var w summaryWaitRecord
				if e = rows.Scan(&k, &b); e != nil || json.Unmarshal([]byte(b), &w) != nil {
					rows.Close()
					return errors.New("invalid pending native summary")
				}
				batch = append(batch, item{k, w})
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return e
			}
			for _, i := range batch {
				if !admitted[i.w.Repo] {
					c.RepairAfter = i.k
					continue
				}
				if e = tx.enqueueSummaryDependency(ctx, i.w.Repo, i.w.Number, "repair/"+epoch+"/"+strconv.FormatInt(c.Through, 10)); e != nil {
					return e
				}
				c.RepairAfter = i.k
			}
			if len(batch) < 64 {
				c.Repair = c.RepairAgain
				c.RepairAgain = false
				c.RepairAfter = ""
			}
		}
		b, _ := json.Marshal(c)
		if string(b) == raw {
			return nil
		}
		return tx.SetAnalyticsState(ctx, key, string(b))
	})
}
func (s *Store) wakeSummaryWaitRange(ctx context.Context, admitted map[int64]bool, pattern, version string) (bool, error) {
	rows, e := s.q().QueryContext(ctx, "select value from analytics_collection_state where name glob ? order by name limit 65", pattern)
	if e != nil {
		return false, e
	}
	var work []summaryWaitRecord
	for rows.Next() {
		var b string
		var w summaryWaitRecord
		if e = rows.Scan(&b); e != nil || json.Unmarshal([]byte(b), &w) != nil {
			rows.Close()
			return false, errors.New("invalid native waiting dependency")
		}
		work = append(work, w)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return false, e
	}
	for _, w := range work[:min(64, len(work))] {
		if !admitted[w.Repo] {
			continue
		}
		if e = s.enqueueSummaryDependency(ctx, w.Repo, w.Number, version); e != nil {
			return false, e
		}
	}
	return len(work) > 64, nil
}
