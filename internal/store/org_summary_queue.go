package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

const summaryJobPrefix = "org_native_summary_job_v1:"

type summaryScan struct {
	Epoch, Model, Prompt string
	Number, Through      int64
	Seeded               bool
}
type OrgSummaryJob struct {
	Number  int
	Version string
}

func summaryNumKey(prefix string, id int64, n int) string {
	return fmt.Sprintf("%s%d:%020d", prefix, id, n)
}
func (s *Store) OrgSummaryNext(ctx context.Context, p OrgSummaryProfile, auth InboxAuthorize) (job OrgSummaryJob, err error) {
	id := p.Policy.RepoID
	scanKey := fmt.Sprintf("org_native_summary_scan_v1:%d", id)
	err = s.WithTx(ctx, func(tx *Store) error {
		job = OrgSummaryJob{}
		en, e := tx.inboxLoad(ctx, id)
		if e != nil || en.Policy != p.Policy {
			return errors.New("native summary subscription unavailable")
		}
		if e = tx.inboxCheck(ctx, en.Policy, auth); e != nil {
			return e
		}
		raw, e := tx.AnalyticsState(ctx, scanKey)
		if e != nil {
			return e
		}
		var scan summaryScan
		if raw != "" && orgCodeDecode(raw, &scan) != nil {
			return errors.New("invalid native summary cursor")
		}
		var seq int64
		if e = tx.q().QueryRowContext(ctx, `select cast(coalesce((select value from analytics_collection_state where name=?),0) as integer)`, inboxKey("s", id)).Scan(&seq); e != nil {
			return e
		}
		if raw == "" || scan.Epoch != en.Epoch || scan.Model != p.Model || scan.Prompt != SummaryPromptVersionV1 || scan.Through < seq-1024 || scan.Through > seq {
			scan = summaryScan{Epoch: en.Epoch, Model: p.Model, Prompt: SummaryPromptVersionV1, Through: seq}
		}
		changed := raw == ""
		enqueue := func(n int, v string) error {
			if n < 1 {
				return nil
			}
			_, e := tx.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at) values(?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now')) on conflict(name) do update set value=excluded.value,updated_at=excluded.updated_at`, summaryNumKey(summaryJobPrefix, id, n), v)
			return e
		}
		// Observe a bounded contiguous native per-repository interval. An overflow
		// restarts only this repository's seed; valid stored summary hashes are reusable.
		end := min(seq, scan.Through+128)
		for i := scan.Through + 1; i <= end; i++ {
			raw, e := tx.AnalyticsState(ctx, fmt.Sprintf("%se:%d:%020d", inboxPrefix, id, i))
			if e != nil {
				return e
			}
			var event InboxChange
			if json.Unmarshal([]byte(raw), &event) != nil || event.Seq != i {
				return errors.New("native summary change interval is incomplete")
			}
			switch event.Table {
			case "threads", "thread_revisions", "thread_checks", "comments", "documents", "thread_exclusions", "thread_excluded_nodes", "thread_key_summaries":
				if event.Number > 0 {
					if e = enqueue(int(event.Number), "change/"+en.Epoch+"/"+strconv.FormatInt(i, 10)); e != nil {
						return e
					}
				}
				if event.Table == "thread_excluded_nodes" && event.Number <= 0 {
					scan.Seeded = false
					scan.Number = 0
				}
			}
			scan.Through = i
			changed = true
		}
		if !scan.Seeded {
			rows, e := tx.q().QueryContext(ctx, `select number from threads indexed by idx_threads_repo_number where repo_id=? and number>? and state='open' and closed_at_local is null order by number limit 64`, id, scan.Number)
			if e != nil {
				return e
			}
			var ns []int
			for rows.Next() {
				var n int
				if e = rows.Scan(&n); e != nil {
					rows.Close()
					return e
				}
				ns = append(ns, n)
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return e
			}
			for _, n := range ns {
				if e = enqueue(n, "seed/"+en.Epoch+"/"+strconv.FormatInt(scan.Through, 10)); e != nil {
					return e
				}
				scan.Number = int64(n)
			}
			scan.Seeded = len(ns) < 64
			changed = true
		}
		if changed {
			b, e := json.Marshal(scan)
			if e != nil {
				return e
			}
			if e = tx.SetAnalyticsState(ctx, scanKey, string(b)); e != nil {
				return e
			}
		}
		var number int
		var version string
		e = tx.q().QueryRowContext(ctx, `select cast(substr(name,?) as integer),value from analytics_collection_state q where q.name glob ? and not exists(select 1 from analytics_collection_state f where f.name=?||substr(q.name,?) and json_extract(f.value,'$.Epoch')=? and julianday(json_extract(f.value,'$.Until'))>julianday('now')) order by q.name limit 1`, len(fmt.Sprintf("%s%d:", summaryJobPrefix, id))+1, fmt.Sprintf("%s%d:*", summaryJobPrefix, id), "org_native_summary_flight_v1:", len(summaryJobPrefix)+1, en.Epoch).Scan(&number, &version)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if number <= 0 || version == "" {
			return errors.New("invalid native summary queue entry")
		}
		job = OrgSummaryJob{number, version}
		return nil
	})
	return
}
func (s *Store) CompleteOrgSummaryJob(ctx context.Context, p OrgSummaryProfile, j OrgSummaryJob, status string, auth InboxAuthorize) error {
	return s.WithTx(ctx, func(tx *Store) error {
		en, e := tx.inboxLoad(ctx, p.Policy.RepoID)
		if e != nil || en.Policy != p.Policy {
			return errors.New("summary owner changed")
		}
		if e = tx.inboxCheck(ctx, en.Policy, auth); e != nil {
			return e
		}
		k := summaryNumKey(summaryJobPrefix, p.Policy.RepoID, j.Number)
		r, e := tx.q().ExecContext(ctx, "delete from analytics_collection_state where name=? and value=?", k, j.Version)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil || n == 0 {
			return e
		}
		return tx.summaryWaitState(ctx, p, j, status == "waiting")
	})
}
func (s *Store) SaveNativeProviderCooldown(ctx context.Context, key string, until time.Time) error {
	return s.WithTx(ctx, func(tx *Store) error {
		raw, e := tx.AnalyticsState(ctx, key)
		if e != nil {
			return e
		}
		if raw != "" {
			prior, e := time.Parse(time.RFC3339Nano, raw)
			if e != nil {
				return e
			}
			if !until.After(prior) {
				return nil
			}
		}
		return tx.SetAnalyticsState(ctx, key, until.UTC().Format(time.RFC3339Nano))
	})
}
