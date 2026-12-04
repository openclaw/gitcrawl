//go:build native_code_overlay

package main

import (
	"crypto/sha1" // Git object identity (owned SHA-1 Git cache), not authorization.
	"encoding/hex"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/openclaw/gitcrawl/internal/codeindex"
	"github.com/openclaw/gitcrawl/internal/orgcode"
)

// ScanCommit has already checked each immutable Git OID and SHA-256. Its
// public result carries the text and SHA-256, but not the validated OID. Fold
// the same Git object identity from resident bytes, without another source
// read, HTTP request, archive staging file, or database writer lock.
func nativeManifest(r codeindex.Result) (orgcode.Receipt, error) {
	m := orgcode.Receipt{FilesIndexed: r.FilesIndexed, BytesIndexed: r.BytesIndexed, SkippedBinary: r.SkippedBinary, SkippedLarge: r.SkippedLarge, SkippedNonRegular: r.SkippedNonRegular, Digest: orgcode.DigestSeed()}
	if r.WorktreeDirty || len(r.GitSHA) != 40 || r.SkippedMissing != 0 || r.SkippedOutsideRoot != 0 || len(r.Documents) != r.FilesIndexed {
		return m, fmt.Errorf("incomplete native object scan")
	}
	order := make([]int, len(r.Documents))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return r.Documents[order[i]].Path < r.Documents[order[j]].Path })
	var total int64
	var prev string
	h := sha1.New()
	var buf [32768]byte
	for _, i := range order {
		d := &r.Documents[i]
		if d.Path <= prev || len(d.Path) > 32768 || path.Clean(d.Path) != d.Path || path.IsAbs(d.Path) || d.Path == "." || d.Path == ".." || strings.HasPrefix(d.Path, "../") || strings.Count(d.Path, "/") > 512 || int64(len(d.Text)) != d.ByteSize {
			return m, fmt.Errorf("invalid native manifest path or size")
		}
		prev = d.Path
		total += d.ByteSize
		h.Reset()
		fmt.Fprintf(h, "blob %d\x00", d.ByteSize)
		for text := d.Text; text != ""; {
			n := copy(buf[:], text)
			h.Write(buf[:n])
			text = text[n:]
		}
		m.Digest = orgcode.DigestNext(m.Digest, orgcode.Member{Path: d.Path, Language: d.Language, BlobOID: hex.EncodeToString(h.Sum(nil)), SHA256: d.ContentHash, ByteSize: d.ByteSize})
	}
	if total != r.BytesIndexed {
		return m, fmt.Errorf("inconsistent native manifest total")
	}
	m.Complete = true
	return m, nil
}
