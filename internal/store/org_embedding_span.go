package store

import (
	"context"
	"errors"
	"unicode"
	"unicode/utf8"
)

// The cursor locates the trimmed, capped value in the already owned SQLite
// field. It carries no source bytes. Scanning even an enormous blank prefix
// or whitespace tail resumes on a later source turn.
type sourceTextSpan struct {
	Cursor, Start              int64
	Bytes, Runes, LastNonSpace int
	Started, Over, Past, Done  bool
}

func (v *sourceTextSpan) consume(text string, end bool, maxRunes, maxBytes int) {
	for at, r := range text {
		n := utf8.RuneLen(r)
		space := unicode.IsSpace(r)
		if !v.Started {
			if space {
				continue
			}
			v.Start = v.Cursor + int64(at)
			v.Started = true
		}
		if v.Over || v.Runes == maxRunes || v.Bytes+n > maxBytes {
			v.Over = true
			if !space {
				v.Past = true
				v.Done = true
				break
			}
			if v.LastNonSpace == v.Bytes {
				v.Done = true
				break
			}
		} else {
			v.Bytes += n
			v.Runes++
			if !space {
				v.LastNonSpace = v.Bytes
			}
		}
	}
	v.Cursor += int64(len(text))
	if end && !v.Done {
		v.Done = true
		v.Bytes = v.LastNonSpace
	}
}
func (s *Store) spanStep(ctx context.Context, span *sourceTextSpan, table, col string, id int64, maxRunes, maxBytes int) (string, bool, error) {
	if !span.Done {
		var b []byte
		e := s.q().QueryRowContext(ctx, "select substr(cast(coalesce("+col+",'')as blob),?,?)from "+table+" where id=?", span.Cursor+1, sourceProofFieldPage+utf8.UTFMax, id).Scan(&b)
		if e != nil {
			return "", false, e
		}
		more := len(b) == sourceProofFieldPage+utf8.UTFMax
		part, e := prefixUTF8(b, more)
		if e != nil {
			return "", false, e
		}
		span.consume(part, !more, maxRunes, maxBytes)
	}
	if !span.Done {
		return "", false, nil
	}
	if span.Bytes == 0 {
		return "", true, nil
	}
	var b []byte
	e := s.q().QueryRowContext(ctx, "select substr(cast("+col+" as blob),?,?) from "+table+" where id=?", span.Start+1, span.Bytes, id).Scan(&b)
	if e != nil || len(b) != span.Bytes || !utf8.Valid(b) {
		if e == nil {
			e = errors.New("native source value changed while preparing its prefix")
		}
		return "", false, e
	}
	return string(b), true, nil
}
