package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"unicode"
	"unicode/utf8"
)

// SQLite trim's explicit Unicode character set matches Go's strings.TrimSpace.
const sourceWhitespace = "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
const sourceProofPrefix = "native_embed_prefix_v2:"
const sourceProofFieldPage = 8192

type sourceInputProof struct {
	Cookie                                             int64
	Actors                                             []inputContributor `json:",omitempty"`
	DocID                                              int64
	TargetScan, TitleFallback, BodyFallback, FieldSpan sourceTextSpan
	SectionIndex, SectionOffset, SectionKind           int
	LabelKind                                          string
	CommentCheckOffset                                 int
	CommentAdmitted                                    bool

	SeenNodes                        map[string]bool `json:",omitempty"`
	ParentNodeHash                   string
	Epoch, Version, Hash             string
	ExcludedSeq, ThreadExcludedSeq   int64
	Done                             bool
	Phase                            int
	Offset                           int
	FieldStarted                     bool
	PreviousSet, PreviousNull        bool
	PreviousTime                     string
	PreviousID, CommentID            int64
	Bytes, Runes, LastNonSpace       int
	Started, PrevASCII, Full, Beyond bool
	FileClock, CommitClock           int64
	UsedFiles                        bool
}
type sourcePrefixMatch struct {
	state         *sourceInputProof
	target, basis string
	bad           bool
}

// Compare only bytes that can actually be transferred. A trailing whitespace
// suffix remains provisional until the true end or another non-space rune.
// Cursors contain offsets/counts and source hashes, never corpus copies.
func (m *sourcePrefixMatch) emit(s string) {
	p := m.state
	for _, r := range s {
		if m.bad || m.complete() {
			return
		}
		if m.basis == "dedupe_text" {
			r = unicode.ToLower(r)
			if r == 0 {
				r = ' '
			}
			ascii := r == ' ' || r == '\t' || r == '\n' || r == '\f' || r == '\r'
			if ascii {
				if p.PrevASCII {
					continue
				}
				r = ' '
			}
			p.PrevASCII = ascii
		}
		space := unicode.IsSpace(r)
		if !p.Started {
			if space {
				continue
			}
			p.Started = true
		}
		n := utf8.RuneLen(r)
		if p.Full || p.Bytes+n > MaxEmbeddingTextBytes || p.Runes == MaxEmbeddingTextRunes {
			p.Full = true
			if !space {
				p.Beyond = true
			}
			continue
		}
		if p.Bytes < len(m.target) {
			if p.Bytes+n > len(m.target) || m.target[p.Bytes:p.Bytes+n] != string(r) {
				m.bad = true
				return
			}
		} else if !space {
			m.bad = true
			return
		}
		p.Bytes += n
		p.Runes++
		if !space {
			p.LastNonSpace = p.Bytes
		}
	}
}
func (m *sourcePrefixMatch) complete() bool {
	p := m.state
	return !m.bad && p.Bytes == len(m.target) && ((p.Full && p.Beyond) || ((p.Bytes == MaxEmbeddingTextBytes || p.Runes == MaxEmbeddingTextRunes) && p.LastNonSpace == p.Bytes))
}
func (m *sourcePrefixMatch) validEnd() bool {
	p := m.state
	if m.bad {
		return false
	}
	size := p.LastNonSpace
	if p.Full && p.Beyond {
		size = p.Bytes
	}
	return size == len(m.target)
}
func prefixUTF8(b []byte, mayContinue bool) (string, error) {
	if mayContinue {
		start := len(b) - 1
		for start >= 0 && !utf8.RuneStart(b[start]) {
			start--
		}
		if start >= 0 && !utf8.FullRune(b[start:]) {
			b = b[:start]
		}
	}
	if !utf8.Valid(b) {
		return "", errors.New("invalid UTF-8 source text")
	}
	return string(b), nil
}
func (s *Store) sourceProofInput(ctx context.Context, p inboxEnrollment, j InboxJob) (EmbeddingTask, string, error) {
	progress, key, old, e := s.loadSourceInputProof(ctx, p, j)
	if e != nil {
		return EmbeddingTask{}, "", e
	}
	if progress.Done && j.Text != "" && j.Hash == progress.Hash && embeddingContentHash(p.Policy.Basis, p.Policy.Model, j.Text) == progress.Hash {
		return EmbeddingTask{ThreadID: j.ThreadID, Text: j.Text, ContentHash: j.Hash}, "ready", nil
	}
	var docID int64
	var kind string
	e = s.q().QueryRowContext(ctx, `select d.id,t.kind from threads t join documents d on d.thread_id=t.id where t.id=? and t.repo_id=?`, j.ThreadID, p.Policy.RepoID).Scan(&docID, &kind)
	if errors.Is(e, sql.ErrNoRows) {
		return EmbeddingTask{}, "waiting", nil
	}
	if e != nil {
		return EmbeddingTask{}, "", e
	}
	if progress.DocID != docID {
		if progress.DocID != 0 {
			progress = sourceInputProof{Cookie: p.Cookie, Epoch: p.Epoch, Version: j.Version, ExcludedSeq: progress.ExcludedSeq, ThreadExcludedSeq: progress.ThreadExcludedSeq, FileClock: progress.FileClock, CommitClock: progress.CommitClock}
		}
		var exact bool
		e = s.q().QueryRowContext(ctx, `select exists(select 1 from threads t join documents d on d.thread_id=t.id where t.id=? and d.id=? and d.title=t.title and coalesce(d.body,'')=coalesce(t.body,''))`, j.ThreadID, docID).Scan(&exact)
		if e != nil || !exact {
			return EmbeddingTask{}, "waiting", e
		}
		_, node, ok, e := s.nativeInputMetadata(ctx, "threads", j.ThreadID)
		if e != nil || !ok {
			return EmbeddingTask{}, "waiting", e
		}
		bad, e := s.NodeExcluded(ctx, node)
		if e != nil || bad {
			return EmbeddingTask{}, "waiting", e
		}
		hash := sha256.Sum256([]byte(node))
		progress.ParentNodeHash = hex.EncodeToString(hash[:])
		progress.DocID = docID
	}
	column := "raw_text"
	if p.Policy.Basis == "dedupe_text" {
		column = "dedupe_text"
	}
	var target string
	var done bool
	for page := 0; page < 8; page++ {
		target, done, e = s.spanStep(ctx, &progress.TargetScan, "documents", column, docID, MaxEmbeddingTextRunes, MaxEmbeddingTextBytes)
		if e != nil {
			return EmbeddingTask{}, "", e
		}
		if done {
			break
		}
	}
	pause := func() (EmbeddingTask, string, error) {
		return EmbeddingTask{}, "preparing", s.saveSourceInputProof(ctx, key, old, progress)
	}
	if !done {
		return pause()
	}
	fallback := false
	if target == "" && p.Policy.Basis == "title_original" {
		fallback = true
		title, ok, e := s.spanStep(ctx, &progress.TitleFallback, "threads", "title", j.ThreadID, MaxEmbeddingTextRunes+1, MaxEmbeddingTextBytes+utf8.UTFMax)
		if e != nil {
			return EmbeddingTask{}, "", e
		}
		if !ok {
			return pause()
		}
		if progress.TitleFallback.Over {
			target = capStringByRunesAndBytes(title, MaxEmbeddingTextRunes, MaxEmbeddingTextBytes)
		} else {
			body, ok, e := s.spanStep(ctx, &progress.BodyFallback, "threads", "body", j.ThreadID, MaxEmbeddingTextRunes+1, MaxEmbeddingTextBytes+utf8.UTFMax)
			if e != nil {
				return EmbeddingTask{}, "", e
			}
			if !ok {
				return pause()
			}
			target = title
			if target != "" && body != "" {
				target += "\n\n"
			}
			target += body
			target = capStringByRunesAndBytes(target, MaxEmbeddingTextRunes, MaxEmbeddingTextBytes)
		}
	}
	if target == "" {
		return EmbeddingTask{}, "waiting", nil
	}
	task := EmbeddingTask{ThreadID: j.ThreadID, Text: target, ContentHash: embeddingContentHash(p.Policy.Basis, p.Policy.Model, target)}
	if progress.Hash != "" && progress.Hash != task.ContentHash {
		return EmbeddingTask{}, "waiting", nil
	}
	progress.Hash = task.ContentHash
	if fallback {
		return task, "ready", nil
	}
	if progress.Done {
		return task, "ready", nil
	}
	match := sourcePrefixMatch{state: &progress, target: target, basis: p.Policy.Basis}

	// Re-enter this exact checkpoint on another normal queue turn if necessary.
	// Each unit handles one bounded source value page or one comment identity.
	for unit := 0; unit < 48 && !progress.Done; unit++ {
		if e = ctx.Err(); e != nil {
			return EmbeddingTask{}, "", e
		}
		switch progress.Phase {
		case 0:
			e = s.emitProofField(ctx, &match, "threads", "title", j.ThreadID, false, "# ", "", false)
		case 1:
			e = s.emitProofField(ctx, &match, "threads", "body", j.ThreadID, p.Policy.Basis == "title_original", "\n\n", " ", true)
		case 2:
			e = s.emitProofLabelStep(ctx, &match, j.ThreadID)
		case 3:
			if progress.CommentID == 0 {
				id, stamp, err := s.nextProofComment(ctx, j.ThreadID, &progress)
				if err != nil {
					return EmbeddingTask{}, "", err
				}
				if id == 0 {
					progress.Phase++
					continue
				}
				progress.CommentID = id
				progress.PreviousID = id
				progress.PreviousNull = !stamp.Valid
				progress.PreviousSet = true
				progress.PreviousTime = stamp.String
			}
			var trimmed string
			if p.Policy.Basis == "title_original" {
				var ok bool
				trimmed, ok, e = s.spanStep(ctx, &progress.FieldSpan, "comments", "body", progress.CommentID, MaxEmbeddingTextRunes+1, MaxEmbeddingTextBytes+utf8.UTFMax)
				if e != nil {
					return EmbeddingTask{}, "", e
				}
				if !ok {
					continue
				}
				if trimmed == "" {
					progress.finishComment()
					continue
				}
			} else if !progress.CommentAdmitted {
				status, err := s.meaningfulDedupeComment(ctx, &progress, len(target))
				if err != nil {
					return EmbeddingTask{}, "", err
				}
				if status == "continue" {
					continue
				}
				if status == "empty" {
					progress.finishComment()
					continue
				}
			}
			if !progress.CommentAdmitted {
				author, ok, err := s.admitProofComment(ctx, j.ThreadID, progress.CommentID, &progress)
				if err != nil || !ok {
					return EmbeddingTask{}, "waiting", err
				}
				progress.CommentAdmitted = true
				if p.Policy.Basis == "title_original" {
					match.emit("\n\n")
					match.emit(author)
					match.emit(": ")
				} else {
					match.emit(" ")
				}
			}
			if p.Policy.Basis == "title_original" {
				match.emit(trimmed)
				if progress.FieldSpan.Past && progress.Full {
					progress.Beyond = true
				}
				progress.finishComment()
			} else {
				e = s.emitProofField(ctx, &match, "comments", "body", progress.CommentID, false, "", "", false)
				if progress.Phase == 4 {
					progress.Phase = 3
					progress.finishComment()
				}
			}

		case 4:
			if kind != "pull_request" {
				progress.Phase++
				continue
			}
			progress.UsedFiles = true
			e = s.emitProofPRStep(ctx, &match, j.ThreadID)
		case 5:
			if !match.validEnd() {
				return EmbeddingTask{}, "waiting", nil
			}
			progress.Done = true
		default:
			return EmbeddingTask{}, "", errors.New("unknown native input proof phase")
		}
		if e != nil {
			return EmbeddingTask{}, "", e
		}
		if match.bad {
			return EmbeddingTask{}, "waiting", nil
		}
		if match.complete() {
			progress.Done = true
		}
	}
	if progress.Done {
		progress.SeenNodes = nil
	}
	b, e := json.Marshal(progress)
	if e != nil {
		return EmbeddingTask{}, "", e
	}
	if string(b) != old {
		if e = s.SetAnalyticsState(ctx, key, string(b)); e != nil {
			return EmbeddingTask{}, "", e
		}
	}
	if progress.Done {
		return task, "ready", nil
	}
	return EmbeddingTask{}, "preparing", nil
}
func (s *Store) emitProofField(ctx context.Context, m *sourcePrefixMatch, table, col string, id int64, trim bool, rawLead, dedupeLead string, skipEmpty bool) error {
	p := m.state
	if trim {
		value, done, e := s.spanStep(ctx, &p.FieldSpan, table, col, id, MaxEmbeddingTextRunes+1, MaxEmbeddingTextBytes+utf8.UTFMax)
		if e != nil || !done {
			return e
		}
		if !skipEmpty || value != "" {
			m.emit(rawLead)
			m.emit(value)
			if p.FieldSpan.Past && p.Full {
				p.Beyond = true
			}
		}
		p.FieldSpan = sourceTextSpan{}
		p.Phase++
		return nil
	}
	var chunk []byte
	e := s.q().QueryRowContext(ctx, "select substr(cast(coalesce("+col+",'')as blob),?,?) from "+table+" where id=?", p.Offset+1, sourceProofFieldPage+utf8.UTFMax, id).Scan(&chunk)
	if e != nil {
		return e
	}
	if !p.FieldStarted {
		if !skipEmpty || len(chunk) > 0 || m.basis == "dedupe_text" {
			if m.basis == "title_original" {
				m.emit(rawLead)
			} else {
				m.emit(dedupeLead)
			}
		}
		p.FieldStarted = true
	}

	more := len(chunk) == sourceProofFieldPage+utf8.UTFMax
	text, e := prefixUTF8(chunk, more)
	if e != nil {
		return e
	}
	m.emit(text)
	p.Offset += len(text)
	if !more {
		p.Offset = 0
		p.FieldStarted = false
		p.Phase++
	}
	return nil
}

func (p *sourceInputProof) finishComment() {
	p.CommentID = 0
	p.Offset = 0
	p.FieldStarted = false
	p.CommentCheckOffset = 0
	p.CommentAdmitted = false
	p.FieldSpan = sourceTextSpan{}
}
