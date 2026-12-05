package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
)

// Local proof/materialization budgets, distinct from the outbound v5 input cap.
// Larger or unprovable editions stay waiting rather than becoming a different input.
const inboxSourceBytes = 64 << 10
const inboxProofComments = 64

func (s *Store) inboxThreadSource(ctx context.Context) string { return s.currentSource(ctx, "threads") }

// Return only the chosen basis; never hydrate all three source columns. The
// octet_length predicates are evaluated in SQLite before values enter Go.
func (s *Store) inboxTask(ctx context.Context, p inboxEnrollment, j InboxJob) (EmbeddingTask, string, error) {
	if p.JournalVersion == 4 && (p.Policy.Basis == "title_original" || p.Policy.Basis == "dedupe_text") {
		mode, e := s.AnalyticsState(ctx, OrgInputProofMode)
		if e != nil {
			return EmbeddingTask{}, "", e
		}
		if mode == "enabled" {
			return s.sourceProofInput(ctx, p, j)
		}
	}
	if p.Policy.Basis == "llm_key_summary" && p.JournalVersion == 4 && p.Policy.Model == "text-embedding-3-large" {
		return s.provedSummaryEmbedding(ctx, p, j)
	}
	var title, body, raw, dedupe, summary string
	src := s.inboxThreadSource(ctx)
	if p.Policy.Basis == "llm_key_summary" {
		query := `select t.title,k.key_text from ` + src + ` t join thread_revisions tr on tr.id=(select latest.id from thread_revisions latest where latest.thread_id=t.id order by ` + s.latestThreadRevisionConsumerOrder(ctx, "latest", "t") + ` limit 1) join thread_key_summaries k on k.id=(select k2.id from thread_key_summaries k2 where k2.thread_revision_id=tr.id and k2.summary_kind='llm_key_summary' order by k2.created_at desc,k2.id desc limit 1) where t.id=? and ` + s.threadRevisionFreshnessPredicate(ctx, "tr", "t") + ` and octet_length(t.title)+octet_length(k.key_text)<=?`
		e := s.q().QueryRowContext(ctx, query, j.ThreadID, inboxSourceBytes).Scan(&title, &summary)
		if errors.Is(e, sql.ErrNoRows) {
			return EmbeddingTask{}, "waiting", nil
		}
		if e != nil {
			return EmbeddingTask{}, "", e
		}
	} else {
		col := "d.raw_text"
		if p.Policy.Basis == "dedupe_text" {
			col = "d.dedupe_text"
		}
		query := `select t.title,coalesce(t.body,''),` + col + ` from threads t join documents d on d.thread_id=t.id where t.id=? and octet_length(t.title)+coalesce(octet_length(t.body),0)+octet_length(` + col + `)<=? and octet_length(d.title)+coalesce(octet_length(d.body),0)<=? and d.title=t.title and coalesce(d.body,'')=coalesce(t.body,'')`
		var selected string
		e := s.q().QueryRowContext(ctx, query, j.ThreadID, inboxSourceBytes, inboxSourceBytes).Scan(&title, &body, &selected)
		if errors.Is(e, sql.ErrNoRows) {
			return EmbeddingTask{}, "waiting", nil
		}
		if e != nil {
			return EmbeddingTask{}, "", e
		}
		if p.Policy.Basis == "dedupe_text" {
			dedupe = selected
		} else {
			raw = selected
		}
	}
	var exclusions bool
	if e := s.q().QueryRowContext(ctx, `select exists(select 1 from thread_excluded_nodes)`).Scan(&exclusions); e != nil {
		return EmbeddingTask{}, "", e
	}
	if exclusions {
		// A historical summary is derived from a revision payload; it does not
		// carry a complete child-node inventory. Never infer permission to send it.
		if p.Policy.Basis == "llm_key_summary" {
			return EmbeddingTask{}, "waiting", nil
		}
		safe, e := s.inboxContributors(ctx, j.ThreadID, title, body, raw, dedupe, p.Policy.Basis)
		if e != nil || !safe {
			return EmbeddingTask{}, "waiting", e
		}
	}
	text, _, e := embeddingTextForBasisWithMeta(p.Policy.Basis, title, body, raw, dedupe, summary)
	if e != nil || text == "" {
		return EmbeddingTask{}, "waiting", e
	}
	text = strings.Clone(text)
	return EmbeddingTask{ThreadID: j.ThreadID, Text: text, ContentHash: embeddingContentHash(p.Policy.Basis, p.Policy.Model, text)}, "ready", nil
}

// ID values are opaque GitHub provider IDs, not arbitrary JSON. A scalar,
// duplicate, case alias, blank, invalid byte or oversized value is no proof.
func inboxNode(raw string) (string, bool) {
	var m map[string]json.RawMessage
	if orgCodeDecode(raw, &m) != nil {
		return "", false
	}
	b, ok := m["node_id"]
	if !ok || len(b) > 514 {
		return "", false
	}
	var node string
	if json.Unmarshal(b, &node) != nil || node == "" || len(node) > 512 {
		return "", false
	}
	for _, v := range []byte(node) {
		if !(v >= 'a' && v <= 'z' || v >= 'A' && v <= 'Z' || v >= '0' && v <= '9' || strings.ContainsRune("_+-/=", rune(v))) {
			return "", false
		}
	}
	return node, true
}

// Reproduce the entire selected document from independently attributable
// current parent/comment bytes. Only fixed-size IDs/lengths are selected until
// the aggregate byte and row budgets have passed. No sorted CTE holds bodies.
func (s *Store) inboxContributors(ctx context.Context, id int64, title, body, raw, dedupe, basis string) (bool, error) {
	budget := inboxSourceBytes - len(title) - len(body) - len(raw) - len(dedupe)
	if budget < 0 {
		return false, nil
	}
	var labels, parentRaw string
	e := s.q().QueryRowContext(ctx, `select coalesce(labels_json,'[]'),raw_json from threads where id=? and coalesce(octet_length(labels_json),2)+octet_length(raw_json)<=?`, id, budget).Scan(&labels, &parentRaw)
	if errors.Is(e, sql.ErrNoRows) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	parent, ok := inboxNode(parentRaw)
	if !ok {
		return false, nil
	}
	bad, e := s.NodeExcluded(ctx, parent)
	if e != nil || bad {
		return false, e
	}
	budget -= len(labels) + len(parentRaw)
	rows, e := s.q().QueryContext(ctx, `select id,deleted_at is not null or is_bot!=0,coalesce(octet_length(body),0)+coalesce(octet_length(author_login),0)+coalesce(octet_length(raw_json),0)+coalesce(octet_length(created_at_gh),0) from comments where thread_id=? limit ?`, id, inboxProofComments+1)
	if e != nil {
		return false, e
	}
	var ids []int64
	seen := 0
	for rows.Next() {
		var k, n int64
		var skip bool
		if e = rows.Scan(&k, &skip, &n); e != nil {
			rows.Close()
			return false, e
		}
		seen++
		if seen > inboxProofComments {
			rows.Close()
			return false, nil
		}
		if skip {
			continue
		}
		if n < 0 || n > int64(budget) {
			rows.Close()
			return false, nil
		}
		budget -= int(n)
		ids = append(ids, k)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return false, e
	}
	type item struct {
		comment Comment
		at      sql.NullString
	}
	nodes := map[string]bool{parent: true}
	var items []item
	for _, k := range ids {
		var v item
		var payload string
		e = s.q().QueryRowContext(ctx, `select coalesce(body,''),coalesce(author_login,''),raw_json,created_at_gh from comments where id=? and thread_id=?`, k, id).Scan(&v.comment.Body, &v.comment.AuthorLogin, &payload, &v.at)
		if e != nil {
			return false, e
		}
		n, ok := inboxNode(payload)
		if !ok {
			return false, nil
		}
		if nodes[n] {
			return false, nil
		}
		nodes[n] = true
		bad, e = s.NodeExcluded(ctx, n)
		if e != nil || bad {
			return false, e
		}
		v.comment.ID = k
		items = append(items, v)
	}
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.at.Valid != b.at.Valid {
			return !a.at.Valid
		}
		if a.at.String != b.at.String {
			return a.at.String < b.at.String
		}
		return a.comment.ID < b.comment.ID
	})
	comments := make([]Comment, 0, len(items))
	for _, v := range items {
		comments = append(comments, v.comment)
	}
	doc := BuildNativeDocument(Thread{Title: title, Body: body, LabelsJSON: labels}, comments, nil, nil)
	if basis == "dedupe_text" {
		return dedupe == doc.DedupeText, nil
	}
	return raw == doc.RawText, nil
}
