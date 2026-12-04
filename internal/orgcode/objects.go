package orgcode

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"path"
	"sort"
	"strings"
	"unicode/utf8"
)

// Non-recursive directory bounds are independent of corpus limits. Refusing an
// oversized directory is not equivalent to accepting a truncated listing.
const MaxTreeBytes = 8 << 20
const MaxTreeEntries = 65536

func component(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, "/\x00") && utf8.ValidString(s)
}
func language(p string) string {
	base := strings.ToLower(path.Base(p))
	if base == "dockerfile" || base == "makefile" {
		return base
	}
	if ext := strings.TrimPrefix(path.Ext(base), "."); ext != "" {
		return ext
	}
	return "text"
}
func objectHash(oid, kind string, size int) hash.Hash {
	var h hash.Hash
	if len(oid) == 40 {
		h = sha1.New()
	} else {
		h = sha256.New()
	}
	fmt.Fprintf(h, "%s %d\x00", kind, size)
	return h
}
func orderKey(ent Entry) string {
	if ent.Type == "tree" {
		return ent.Name + "/"
	}
	return ent.Name
}
func cacheTree(ctx context.Context, tx *sql.Tx, oid string, entries []Entry) error {
	if len(entries) > MaxTreeEntries {
		return fmt.Errorf("%w: directory entry count", ErrLimit)
	}
	entries = append([]Entry(nil), entries...) // Never sort or normalize caller-owned storage.
	seen := make(map[string]bool, len(entries))
	total := 0
	for i, ent := range entries {
		if !component(ent.Name) || seen[ent.Name] || len(oid) != len(ent.SHA) || !validOID(ent.SHA) {
			return errors.New("invalid Git tree entry")
		}
		seen[ent.Name] = true
		switch ent.Mode {
		case "040000", "40000":
			if ent.Type != "tree" {
				return errors.New("invalid tree mode")
			}
			entries[i].Mode = "40000"
		case "100644", "100755", "120000":
			if ent.Type != "blob" || ent.Size < 0 {
				return errors.New("invalid blob metadata")
			}
		case "160000":
			if ent.Type != "commit" {
				return errors.New("invalid submodule metadata")
			}
		default:
			return errors.New("unsupported Git tree mode")
		}
		total += len(entries[i].Mode) + 2 + len(ent.Name) + len(oid)/2
		if total > MaxTreeBytes {
			return fmt.Errorf("%w: directory bytes", ErrLimit)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return orderKey(entries[i]) < orderKey(entries[j]) })
	h := objectHash(oid, "tree", total)
	for _, ent := range entries {
		fmt.Fprintf(h, "%s %s\x00", ent.Mode, ent.Name)
		raw, _ := hex.DecodeString(ent.SHA)
		h.Write(raw)
	}
	if hex.EncodeToString(h.Sum(nil)) != oid {
		return errors.New("Git tree checksum mismatch")
	}
	st, err := tx.PrepareContext(ctx, "INSERT OR REPLACE INTO entries VALUES(?,?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer st.Close()
	for _, ent := range entries {
		if _, err = st.ExecContext(ctx, oid, orderKey(ent), ent.Name, ent.Mode, ent.SHA, ent.Size); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO trees VALUES(?)", oid)
	return err
}
func cacheBlob(ctx context.Context, tx *sql.Tx, oid string, size int64, data []byte) (string, error) {
	if int64(len(data)) != size {
		return "", errors.New("Git blob byte count mismatch")
	}
	h := objectHash(oid, "blob", len(data))
	h.Write(data)
	if hex.EncodeToString(h.Sum(nil)) != oid {
		return "", errors.New("Git blob checksum mismatch")
	}
	sum := ""
	var body any
	if utf8.Valid(data) && bytes.IndexByte(data, 0) < 0 {
		sum = fmt.Sprintf("%x", sha256.Sum256(data))
		body = string(data)
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO blobs VALUES(?,?,?,?)", oid, size, sum, body)
	return sum, err
}
