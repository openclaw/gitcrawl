package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

func (s *Store) nextProofComment(ctx context.Context, tid int64, p *sourceInputProof) (int64, sql.NullString, error) {
	lookup := func(clause string, args ...any) (int64, sql.NullString, error) {
		var id int64
		var stamp sql.NullString
		q := "select id,created_at_gh from comments indexed by " + nativeInputIndexName + " where thread_id=? and is_bot=0 and deleted_at is null " + clause + " order by created_at_gh,id limit 1"
		e := s.q().QueryRowContext(ctx, q, append([]any{tid}, args...)...).Scan(&id, &stamp)
		if errors.Is(e, sql.ErrNoRows) {
			return 0, stamp, nil
		}
		return id, stamp, e
	}
	if !p.PreviousSet {
		return lookup("")
	}
	if p.PreviousNull {
		id, at, e := lookup("and created_at_gh is null and id>?", p.PreviousID)
		if e != nil || id != 0 {
			return id, at, e
		}
		return lookup("and created_at_gh is not null")
	}
	return lookup("and (created_at_gh,id)>(?,?)", p.PreviousTime, p.PreviousID)
}
func (s *Store) meaningfulDedupeComment(ctx context.Context, p *sourceInputProof, targetBytes int) (string, error) {
	var b []byte
	e := s.q().QueryRowContext(ctx, "select substr(cast(coalesce(body,'')as blob),?,?) from comments where id=?", p.CommentCheckOffset+1, sourceProofFieldPage+utf8.UTFMax, p.CommentID).Scan(&b)
	if e != nil {
		return "", e
	}
	more := len(b) == sourceProofFieldPage+utf8.UTFMax
	v, e := prefixUTF8(b, more)
	if e != nil {
		return "", e
	}
	for _, r := range v {
		ascii := r == 0 || r == ' ' || r == '\t' || r == '\f' || r == '\n' || r == '\r'
		if !ascii && !(p.Bytes >= targetBytes && p.LastNonSpace == targetBytes && unicode.IsSpace(r)) {
			return "content", nil
		}
	}
	p.CommentCheckOffset += len(v)
	if more {
		return "continue", nil
	}
	return "empty", nil
}
func (s *Store) admitProofComment(ctx context.Context, tid, id int64, p *sourceInputProof) (string, bool, error) {
	meta, node, ok, e := s.nativeInputMetadata(ctx, "comments", id)
	if e != nil || !ok {
		return "", false, e
	}
	held, e := s.NodeExcluded(ctx, node)
	if e != nil || held {
		return "", false, e
	}
	digest := sha256.Sum256([]byte(node))
	key := hex.EncodeToString(digest[:])
	if p.SeenNodes == nil {
		p.SeenNodes = map[string]bool{}
	}
	if p.SeenNodes[key] || key == p.ParentNodeHash {
		return "", false, nil
	}
	var author, kind, published string
	e = s.q().QueryRowContext(ctx, "select coalesce(author_login,''),comment_type,coalesce(publication_at_gh,'') from comments where id=? and thread_id=? and deleted_at is null and is_bot=0", id, tid).Scan(&author, &kind, &published)
	if errors.Is(e, sql.ErrNoRows) {
		return "", false, nil
	}
	if e != nil {
		return "", false, e
	}
	raw, _ := json.Marshal(meta)
	c := Comment{CommentType: kind, RawJSON: string(raw)}
	c.Publication = CommentPublication(kind, string(raw))
	if !orgSummaryPublicComment(c) || (published != "" && ProviderTime(published) != c.Publication.Published) {
		return "", false, nil
	}
	p.SeenNodes[key] = true
	p.Actors = append(p.Actors, inputContributor{id, kind, published})
	return author, true, nil
}
func (s *Store) seedPriorProofWaits(ctx context.Context, p inboxEnrollment) error {
	return s.requeuePriorInputWaits(ctx, p, fmt.Sprintf("native_embed_prefix_wait_cursor_v2:%d", p.Policy.RepoID))
}
func (s *Store) requeuePriorInputWaits(ctx context.Context, p inboxEnrollment, marker string) error {
	last, e := s.AnalyticsState(ctx, marker)
	if e != nil || last == "done/"+p.Epoch {
		return e
	}
	start := ""
	if strings.HasPrefix(last, p.Epoch+"/") {
		start = strings.TrimPrefix(last, p.Epoch+"/")
	}
	rows, e := s.q().QueryContext(ctx, "select name,value from analytics_collection_state where name glob ? and name>? order by name limit 64", inboxKey("w", p.Policy.RepoID)+":*", start)
	if e != nil {
		return e
	}
	type ref struct {
		k string
		j InboxJob
	}
	var page []ref
	for rows.Next() {
		var k, raw string
		var j InboxJob
		if e = rows.Scan(&k, &raw); e != nil || json.Unmarshal([]byte(raw), &j) != nil || j.RepoID != p.Policy.RepoID || j.ThreadID <= 0 {
			rows.Close()
			return errors.New("invalid source waiting ref")
		}
		page = append(page, ref{k, j})
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	for _, v := range page {
		raw, _ := json.Marshal(v.j)
		_, e = s.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at) values(?,json_set(?,'$.Version',lower(hex(randomblob(16)))),strftime('%Y-%m-%dT%H:%M:%fZ','now')) on conflict(name) do nothing`, inboxJobKey(v.j), string(raw))
		if e != nil {
			return e
		}
		start = v.k
	}
	next := p.Epoch + "/" + start
	if len(page) < 64 {
		next = "done/" + p.Epoch
	}
	return s.SetAnalyticsState(ctx, marker, next)
}
