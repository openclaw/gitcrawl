//go:build native_code_overlay

package main

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/openclaw/gitcrawl/internal/codeindex"
)

func TestNativeManifestCommonGolden(t *testing.T) {
	text := "package color\n"
	d := codeindex.Document{Path: "old.go", Text: text, ByteSize: int64(len(text)), Language: "go", ContentHash: fmt.Sprintf("%x", sha256.Sum256([]byte(text)))}
	r := codeindex.Result{GitSHA: strings.Repeat("a", 40), Documents: []codeindex.Document{d}, FilesIndexed: 1, BytesIndexed: d.ByteSize, SkippedNonRegular: 3, SkippedBinary: 2, SkippedLarge: 4}
	m, e := nativeManifest(r)
	if e != nil || m.Digest != "8abdf1c890ef6c791a01a7529ddf2c93787eb33130d5b119bf3b67af0d3ba11e" || m.SkippedBinary != 2 || m.SkippedNonRegular != 3 || m.SkippedLarge != 4 {
		t.Fatal(m, e)
	}
	r.Documents = append(r.Documents, d)
	r.FilesIndexed++
	r.BytesIndexed *= 2
	if _, e = nativeManifest(r); e == nil {
		t.Fatal("duplicate accepted")
	}
}
func BenchmarkNativeManifestFlagship(b *testing.B) {
	const n = 67970
	const size = 9200
	text := strings.Repeat("x", size)
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(text)))
	r := codeindex.Result{GitSHA: strings.Repeat("a", 40), Documents: make([]codeindex.Document, n), FilesIndexed: n, BytesIndexed: n * size}
	for i := range r.Documents {
		r.Documents[i] = codeindex.Document{Path: fmt.Sprintf("src/%05d.go", n-i), Language: "go", Text: text, ByteSize: size, ContentHash: hash}
	}
	b.SetBytes(r.BytesIndexed)
	b.ReportAllocs()
	for b.Loop() {
		if _, e := nativeManifest(r); e != nil {
			b.Fatal(e)
		}
	}
}
