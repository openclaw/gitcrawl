package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

type proofWakeCursor struct {
	Epoch               string
	Generation, Through int64
	Allowed             map[int64]bool
}

// Independently retained PR children and comment-kind/publication changes may
// repair inputs parked by an earlier owner without rewriting the document.
func (s *Store) AdvanceOrgEmbeddingProofChanges(ctx context.Context, org, epoch string, generation int64, allowed map[int64]bool) error {
	mode, e := s.AnalyticsState(ctx, OrgInputProofMode)
	if e != nil || mode != "enabled" {
		return e
	}
	cursorKey := "native_embed_prefix_dependencies_v1:" + org
	return s.WithTx(ctx, func(tx *Store) error {
		if e := tx.CheckInboxJournal(ctx, epoch, generation); e != nil {
			return e
		}
		var high, low, changed int64
		e := tx.q().QueryRowContext(ctx, `select (select value from change_contract_sequence),coalesce((select min(seq) from change_contract_log),0),coalesce((select max(last_seq)from change_contract_tables where table_id in(12,13,15)),0)`).Scan(&high, &low, &changed)
		if e != nil {
			return e
		}
		raw, e := tx.AnalyticsState(ctx, cursorKey)
		if e != nil {
			return e
		}
		var c proofWakeCursor
		if raw != "" && orgCodeDecode(raw, &c) != nil {
			return errors.New("invalid native proof dependency cursor")
		}
		gap := c.Through < low-1 && changed > c.Through
		if c.Epoch != epoch || c.Generation != generation || c.Through > high || gap {
			c = proofWakeCursor{Epoch: epoch, Generation: generation, Through: high}
		}
		for rid := range allowed {
			if !c.Allowed[rid] {
				if e = tx.SetAnalyticsState(ctx, fmt.Sprintf("native_embed_prefix_wait_cursor_v1:%d", rid), ""); e != nil {
					return e
				}
			}
		}
		c.Allowed = allowed
		if changed <= c.Through {
			c.Through = high
		} else {
			end := min(high, c.Through+4096)
			rows, e := tx.q().QueryContext(ctx, "select seq,table_id,row_key from change_contract_log where seq>? and seq<=? and table_id in(12,13,15) order by seq limit 128", c.Through, end)
			if e != nil {
				return e
			}
			type change struct {
				seq, table int64
				key        string
			}
			var batch []change
			for rows.Next() {
				var v change
				if e = rows.Scan(&v.seq, &v.table, &v.key); e != nil {
					rows.Close()
					return e
				}
				batch = append(batch, v)
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return e
			}
			for _, v := range batch {
				var tid, rid int64
				if v.table == 15 {
					var cid int64
					if json.Unmarshal([]byte(v.key), &cid) != nil {
						return errors.New("unrecognized native comment key")
					}
					e = tx.q().QueryRowContext(ctx, "select thread_id from comments where id=?", cid).Scan(&tid)
					if e != nil && !errors.Is(e, sql.ErrNoRows) {
						return e
					}
				} else {
					var keys []json.RawMessage
					if json.Unmarshal([]byte(v.key), &keys) != nil || len(keys) != 2 || json.Unmarshal(keys[0], &tid) != nil {
						return errors.New("unrecognized native PR child key")
					}
				}
				c.Through = v.seq
				if tid <= 0 {
					continue
				}
				e = tx.q().QueryRowContext(ctx, "select repo_id from threads where id=?", tid).Scan(&rid)
				if errors.Is(e, sql.ErrNoRows) {
					continue
				}
				if e != nil {
					return e
				}
				if !allowed[rid] {
					continue
				}
				wait := fmt.Sprintf("%sw:%d:%d", inboxPrefix, rid, tid)
				q := fmt.Sprintf("%sq:%d:%d", inboxPrefix, rid, tid)
				_, e = tx.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at) select ?,json_set(value,'$.Version',lower(hex(randomblob(16)))),strftime('%Y-%m-%dT%H:%M:%fZ','now') from analytics_collection_state where name=? on conflict(name) do nothing`, q, wait)
				if e != nil {
					return e
				}
			}
			if len(batch) < 128 {
				c.Through = end
			}
		}
		next, _ := json.Marshal(c)
		if string(next) == raw {
			return nil
		}
		return tx.SetAnalyticsState(ctx, cursorKey, string(next))
	})
}
