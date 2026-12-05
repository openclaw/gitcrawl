package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

type inputContributor struct {
	ID        int64
	Kind      string
	Published string
}

func (s *Store) nativeInputMetadata(ctx context.Context, table string, id int64) (map[string]json.RawMessage, string, bool, error) {
	// Project only permission-bearing metadata, preserving absent/null, JSON types
	// and exact key spelling. Reject ambiguous authority fields. SQL never returns
	// a provider body merely to establish the node's identity or publication.
	const keys = "'node_id','_graphql','state','draft','isdraft','isminimized','is_minimized','minimizedreason','minimized_reason','created_at','createdat','submitted_at','submittedat','published_at','publishedat'"
	query := `with source as(select case when json_valid(raw_json) then raw_json else '{}' end j from ` + table + ` where id=?),
 meta as(select 0 layer,e.key,e.type,e.atom from source,json_each(j) e where lower(e.key) in (` + keys + `) union all select 1,e.key,e.type,e.atom from source,json_each(j,'$._graphql') e where lower(e.key) in (` + keys + `))
 select layer,key,type,case when type='text' and octet_length(atom)<=1024 then json_quote(atom) when type in('true','false','null') then type else '' end from meta`
	rows, e := s.q().QueryContext(ctx, query, id)
	if e != nil {
		return nil, "", false, e
	}
	defer rows.Close()
	layers := [2]map[string]json.RawMessage{{}, {}}
	seen := [2]map[string]bool{{}, {}}
	hasGraph := false
	allow := map[string]bool{"node_id": true, "_graphql": true, "state": true, "draft": true, "isDraft": true, "isMinimized": true, "is_minimized": true, "minimizedReason": true, "minimized_reason": true, "created_at": true, "createdAt": true, "submitted_at": true, "submittedAt": true, "published_at": true, "publishedAt": true}
	for rows.Next() {
		var level int
		var key, typ, value string
		if e = rows.Scan(&level, &key, &typ, &value); e != nil {
			return nil, "", false, e
		}
		if !allow[key] || seen[level][strings.ToLower(key)] {
			return nil, "", false, nil
		}
		seen[level][strings.ToLower(key)] = true
		if level == 0 && key == "_graphql" {
			if typ != "object" {
				return nil, "", false, nil
			}
			hasGraph = true
			continue
		}
		if value == "" {
			return nil, "", false, nil
		}
		layers[level][key] = json.RawMessage(value)
	}
	if e = rows.Err(); e != nil {
		return nil, "", false, e
	}
	if hasGraph {
		v, _ := json.Marshal(layers[1])
		layers[0]["_graphql"] = v
	}
	b, e := json.Marshal(layers[0])
	if e != nil {
		return nil, "", false, e
	}
	node, ok := inboxNode(string(b))
	return layers[0], node, ok, nil
}
func (s *Store) proofActorsCurrent(ctx context.Context, actors []inputContributor, tid int64) (bool, error) {
	if len(actors) == 0 {
		return true, nil
	}
	b, e := json.Marshal(actors)
	if e != nil {
		return false, e
	}
	var matches bool
	e = s.q().QueryRowContext(ctx, `select not exists(select 1 from json_each(?) j left join comments c on c.id=json_extract(j.value,'$.ID') where c.id is null or c.thread_id<>? or c.comment_type<>json_extract(j.value,'$.Kind') or coalesce(c.publication_at_gh,'')<>json_extract(j.value,'$.Published') or c.deleted_at is not null or c.is_bot<>0)`, string(b), tid).Scan(&matches)
	return matches, e
}
func (s *Store) proofClock(ctx context.Context) (int64, int64, int64, int64, error) {
	var hold, parent, file, commit int64
	e := s.q().QueryRowContext(ctx, `select (select last_seq from change_contract_tables where table_name='thread_excluded_nodes'),(select last_seq from change_contract_tables where table_name='thread_exclusions'),(select last_seq from change_contract_tables where table_name='pull_request_files'),(select last_seq from change_contract_tables where table_name='pull_request_commits')`).Scan(&hold, &parent, &file, &commit)
	return hold, parent, file, commit, e
}
func (s *Store) loadSourceInputProof(ctx context.Context, p inboxEnrollment, j InboxJob) (sourceInputProof, string, string, error) {
	attested, e := s.AnalyticsState(ctx, nativeInputCookieKey)
	if e != nil || attested != strconv.FormatInt(p.Cookie, 10) {
		return sourceInputProof{}, "", "", errors.New("ordered input source requires schema requalification")
	}
	key := fmt.Sprintf("%s%d:%d:%s", sourceProofPrefix, j.RepoID, j.ThreadID, p.Policy.Basis)
	old, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return sourceInputProof{}, key, old, e
	}
	var v sourceInputProof
	if old != "" && orgCodeDecode(old, &v) != nil {
		return v, key, old, errors.New("invalid native input proof checkpoint")
	}
	if v.Bytes < 0 || v.Bytes > MaxEmbeddingTextBytes || v.Runes < 0 || v.Runes > MaxEmbeddingTextRunes || v.LastNonSpace < 0 || v.LastNonSpace > v.Bytes || v.Offset < 0 || v.Phase < 0 || v.Phase > 5 {
		return v, key, old, errors.New("invalid native proof offsets")
	}
	hs, ps, fs, cs, e := s.proofClock(ctx)
	if e != nil {
		return v, key, old, e
	}
	current, e := s.proofActorsCurrent(ctx, v.Actors, j.ThreadID)
	if e != nil {
		return v, key, old, e
	}
	if !current || v.Cookie != p.Cookie || v.Epoch != p.Epoch || v.Version != j.Version || v.ExcludedSeq != hs || v.ThreadExcludedSeq != ps || v.UsedFiles && (v.FileClock != fs || v.CommitClock != cs) {
		v = sourceInputProof{Cookie: p.Cookie, Epoch: p.Epoch, Version: j.Version, ExcludedSeq: hs, ThreadExcludedSeq: ps, FileClock: fs, CommitClock: cs}
	}
	return v, key, old, nil
}
func (s *Store) saveSourceInputProof(ctx context.Context, key, old string, v sourceInputProof) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	if string(b) != old {
		return s.SetAnalyticsState(ctx, key, string(b))
	}
	return nil
}
