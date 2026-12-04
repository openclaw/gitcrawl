package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"
)

// Folded duplicate keys are ambiguous even in nested provider metadata. Never
// include input bytes/values in an error (metadata can contain descriptions).
func coverageValue(raw []byte) (any, error) {
	if !utf8.Valid(raw) {
		return nil, errCoverage
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var visit func(int) (any, error)
	visit = func(depth int) (any, error) {
		if depth > 40 {
			return nil, errCoverage
		}
		t, e := d.Token()
		if e != nil {
			return nil, errCoverage
		}
		switch t {
		case json.Delim('{'):
			m := map[string]any{}
			seen := map[string]bool{}
			for d.More() {
				k, e := d.Token()
				s, ok := k.(string)
				if e != nil || !ok || seen[strings.ToLower(s)] {
					return nil, errCoverage
				}
				seen[strings.ToLower(s)] = true
				v, e := visit(depth + 1)
				if e != nil {
					return nil, e
				}
				m[s] = v
			}
			if t, e = d.Token(); e != nil || t != json.Delim('}') {
				return nil, errCoverage
			}
			return m, nil
		case json.Delim('['):
			a := []any{}
			for d.More() {
				v, e := visit(depth + 1)
				if e != nil {
					return nil, e
				}
				a = append(a, v)
			}
			if t, e = d.Token(); e != nil || t != json.Delim(']') {
				return nil, errCoverage
			}
			return a, nil
		default:
			return t, nil
		}
	}
	v, e := visit(0)
	if e != nil {
		return nil, e
	}
	if _, e = d.Token(); e != io.EOF {
		return nil, errCoverage
	}
	return v, nil
}

// Records from our own v1 writers have exact field names, types and presence,
// including legitimate zero counts. Decode/re-encode comparison catches missing,
// null, unknown and case-variant fields without hand-maintained parallel types.
func coverageState(ctx context.Context, tx *sql.Tx, key string, limit int, out any) (bool, error) {
	rows, e := tx.QueryContext(ctx, `SELECT CASE WHEN length(CAST(value AS BLOB))<=? THEN value END FROM analytics_collection_state WHERE name=? LIMIT 2`, limit, key)
	if e != nil {
		return false, e
	}
	defer rows.Close()
	if !rows.Next() {
		return false, rows.Err()
	}
	var raw []byte
	if e = rows.Scan(&raw); e != nil {
		return false, e
	}
	if rows.Next() {
		return false, errCoverage
	}
	if e = rows.Err(); e != nil {
		return false, e
	}
	v, e := coverageValue(raw)
	if e != nil || v == nil || json.Unmarshal(raw, out) != nil {
		return false, errCoverage
	}
	round, e := json.Marshal(out)
	if e != nil {
		return false, errCoverage
	}
	expected, e := coverageValue(round)
	if e != nil || !reflect.DeepEqual(v, expected) {
		return false, errCoverage
	}
	return true, nil
}
func coveragePublicLocal(ctx context.Context, tx *sql.Tx, l coverageLocal, orgID string) (bool, error) {
	var raw []byte
	if err := tx.QueryRowContext(ctx, `SELECT CASE WHEN length(CAST(raw_json AS BLOB))<=? THEN raw_json END FROM repositories WHERE id=?`, coverageMetaBytes, l.LocalID).Scan(&raw); err != nil {
		return false, err
	}
	v, e := coverageValue(raw)
	m, ok := v.(map[string]any)
	if e != nil || !ok {
		return false, errCoverage
	}
	if m["id"] != json.Number(l.ID) || m["full_name"] != l.orgBinding.Name || m["node_id"] != l.Node || m["private"] != false || m["visibility"] != "public" {
		return false, errCoverage
	}
	if n, ok := m["name"]; ok && n != l.Name {
		return false, errCoverage
	}
	for key := range m {
		if strings.EqualFold(key, "owner") && key != "owner" {
			return false, errCoverage
		}
	}
	value, present := m["owner"]
	if !present {
		return false, nil
	}
	o, ok := value.(map[string]any)
	if !ok {
		return false, errCoverage
	}
	missing := false
	for k, want := range map[string]any{"id": json.Number(orgID), "login": l.Owner, "type": "Organization"} {
		for key := range o {
			if key != k && strings.EqualFold(key, k) {
				return false, errCoverage
			}
		}
		if v, ok := o[k]; !ok {
			missing = true
		} else if v != want {
			return false, errCoverage
		}
	}
	return !missing, nil
}
