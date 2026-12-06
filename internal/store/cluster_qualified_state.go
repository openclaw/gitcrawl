package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

func (s *Store) qualifiedClusterState(ctx context.Context, repo int64) (string, error) {
	h := sha256.New()
	enc := json.NewEncoder(h)
	// Includes curation, closures, memberships and output generation. Source
	// collection does not update these tables; clocks here belong to curation.
	for _, q := range []string{
		"select * from cluster_runs where repo_id=? order by id",
		"select * from cluster_groups where repo_id=? order by id",
		"select * from cluster_memberships where cluster_id in(select id from cluster_groups where repo_id=?) order by cluster_id,thread_id",
		"select * from cluster_overrides where repo_id=? order by id",
		"select * from cluster_closures where cluster_id in(select id from cluster_groups where repo_id=?) order by cluster_id",
		"select * from cluster_aliases where cluster_id in(select id from cluster_groups where repo_id=?) order by cluster_id,alias_slug",
		"select * from clusters where repo_id=? order by id",
		"select * from cluster_members where cluster_id in(select id from clusters where repo_id=?) order by cluster_id,thread_id",
	} {
		enc.Encode(q)
		rows, e := s.q().QueryContext(ctx, q, repo)
		if e != nil {
			return "", e
		}
		cols, e := rows.Columns()
		if e != nil {
			rows.Close()
			return "", e
		}
		enc.Encode(cols)
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if e = rows.Scan(ptrs...); e != nil {
				rows.Close()
				return "", e
			}
			for i, col := range cols {
				if col == "stats_json" && vals[i] != nil {
					var obj map[string]any
					var raw []byte
					switch v := vals[i].(type) {
					case string:
						raw = []byte(v)
					case []byte:
						raw = v
					default:
						rows.Close()
						return "", fmt.Errorf("invalid stats type")
					}
					decoder := json.NewDecoder(bytes.NewReader(raw))
					decoder.UseNumber()
					if e = decoder.Decode(&obj); e != nil {
						rows.Close()
						return "", e
					}
					if native, ok := obj["native_producer"].(map[string]any); ok {
						delete(native, "state_sha256")
					}
					canonical, _ := json.Marshal(obj)
					vals[i] = string(canonical)
				}
			}
			if e = enc.Encode(vals); e != nil {
				rows.Close()
				return "", e
			}
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return "", e
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
