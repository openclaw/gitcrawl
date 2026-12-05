package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"unicode/utf8"
)

// SQLite performs the native ordering, trimming and uniqueness operations.
// Only a bounded part of one contributing value crosses the database boundary
// in each unit. The position commits with the prefix digest across turns.
func (s *Store) emitSectionValue(ctx context.Context, m *sourcePrefixMatch, query, lead string, args ...any) (bool, error) {
	p := m.state
	var b []byte
	params := []any{p.SectionOffset + 1, sourceProofFieldPage + utf8.UTFMax}
	params = append(params, args...)
	params = append(params, p.SectionIndex)
	e := s.q().QueryRowContext(ctx, "select substr(cast(v as blob),?,?) from ("+query+") limit 1 offset ?", params...).Scan(&b)
	if errors.Is(e, sql.ErrNoRows) {
		return true, nil
	}
	if e != nil {
		return false, e
	}
	if p.SectionOffset == 0 {
		m.emit(lead)
	}
	more := len(b) == sourceProofFieldPage+utf8.UTFMax
	part, e := prefixUTF8(b, more)
	if e != nil {
		return false, e
	}
	m.emit(part)
	if more {
		p.SectionOffset += len(part)
	} else {
		p.SectionIndex++
		p.SectionOffset = 0
	}
	return false, nil
}

func (s *Store) emitProofLabelStep(ctx context.Context, m *sourcePrefixMatch, tid int64) error {
	p := m.state
	if p.LabelKind == "" {
		// Go's native builder accepts an array of label objects or legacy strings.
		// The common small case uses its exact decoder, including historical layouts.
		var short sql.NullString
		e := s.q().QueryRowContext(ctx, "select case when length(cast(coalesce(labels_json,'[]')as blob))<=? then coalesce(labels_json,'[]') end from threads where id=?", sourceProofFieldPage, tid).Scan(&short)
		if e != nil {
			return e
		}
		if short.Valid {
			names := NativeDocumentLabelNames(short.String)
			if m.basis == "title_original" {
				if len(names) > 0 {
					m.emit("\n\nLabels: ")
					m.emit(strings.Join(names, ", "))
				}
			} else {
				m.emit(" ")
				m.emit(strings.Join(names, " "))
			}
			p.Phase++
			return nil
		}
		const kinds = `with a(v) as (select case when json_valid(labels_json) then case when json_type(labels_json)='array' then labels_json end end from threads where id=?), x as(select j.type t,j.value v from a,json_each(a.v) j)
		select case when (select v from a) is null then 'empty' when not exists(select 1 from x where t not in('text','null')) then 'text'
		when not exists(select 1 from x where t not in('object','null') or (t='object' and exists(select 1 from json_each(case when t='object' then v end) n where lower(n.key)='name' and n.type not in('text','null')))) then 'object' else 'empty' end`
		if e = s.q().QueryRowContext(ctx, kinds, tid).Scan(&p.LabelKind); e != nil {
			return e
		}
	}
	query := `select trim(value,?) v from threads,json_each(threads.labels_json) where threads.id=? and type='text' and trim(value,?)<>'' order by cast(key as integer)`
	if p.LabelKind == "object" {
		query = `with labels as(select j.key ord,(select n.value from json_each(case when j.type='object' then j.value end) n where lower(n.key)='name' and n.type='text' order by n.id desc limit 1) name from threads,json_each(threads.labels_json) j where threads.id=?)
		select trim(name,?) v from labels where trim(name,?)<>'' order by cast(ord as integer)`
	}
	lead := " "
	if m.basis == "title_original" {
		if p.SectionIndex == 0 {
			lead = "\n\nLabels: "
		} else {
			lead = ", "
		}
	}
	var done bool
	var e error
	switch p.LabelKind {
	case "text":
		done, e = s.emitSectionValue(ctx, m, query, lead, sourceWhitespace, tid, sourceWhitespace)
	case "object":
		done, e = s.emitSectionValue(ctx, m, query, lead, tid, sourceWhitespace, sourceWhitespace)
	case "empty":
		done = true
	default:
		return errors.New("unrecognized label proof shape")
	}
	if done {
		if p.SectionIndex == 0 && m.basis == "dedupe_text" {
			m.emit(" ")
		}
		p.SectionIndex, p.SectionOffset = 0, 0
		p.Phase++
	}
	return e
}
func (s *Store) emitProofPRStep(ctx context.Context, m *sourcePrefixMatch, tid int64) error {
	p := m.state
	lead := " "
	if m.basis == "title_original" {
		lead = "\n- "
		if p.SectionIndex == 0 {
			if p.SectionKind == 0 {
				lead = "\n\nChanged files:" + lead
			} else {
				lead = "\n\nCommits:" + lead
			}
		}
	}
	var done bool
	var e error
	if p.SectionKind == 0 {
		q := `select v from (select trim(path,?) v from pull_request_files where thread_id=? union select trim(previous_path,?) v from pull_request_files where thread_id=?) where v is not null and v<>'' order by v limit ?`
		done, e = s.emitSectionValue(ctx, m, q, lead, sourceWhitespace, tid, sourceWhitespace, tid, maxChangedFilePaths)
	} else {
		q := `with c as(select rowid ord,trim(message,?) m from pull_request_commits where thread_id=? and deleted_at is null), ss as(select ord,trim(case when instr(m,char(10))>0 then substr(m,1,instr(m,char(10))-1) else m end,?) v from c) select v from ss where v<>'' order by ord limit ?`
		done, e = s.emitSectionValue(ctx, m, q, lead, sourceWhitespace, tid, sourceWhitespace, maxCommitSubjects)
	}
	if done {
		p.SectionIndex, p.SectionOffset = 0, 0
		p.SectionKind++
		if p.SectionKind == 2 {
			p.Phase++
		}
	}
	return e
}
