// Package orgcode stages authenticated immutable Git objects in a private,
// repository-bound database. It performs no network or native archive writes.
package orgcode

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type Head struct{ RepoID, NodeID, FullName, Branch, Commit, Tree string }
type Entry struct {
	Name, Mode, Type, SHA string
	Size                  int64
}

// Source must cap and decode a single non-recursive tree response, reject
// truncation, and respect ctx. SHA verification in the engine is independent.
type Source interface {
	FetchTree(context.Context, string) ([]Entry, error)
	FetchBlob(context.Context, string, int64) ([]byte, error)
}
type Limits struct {
	MaxFileBytes, MaxTotalBytes, MaxCacheBytes int64
	MaxFiles                                   int
}

// Budget regulates provider requests, decoded blob bytes and local traversal
// units. A fetched directory is one bounded unit (see MaxTreeBytes). Zero means
// use the defaults. Positive MaxBlobBytes must admit a single policy-sized file.
type Budget struct {
	MaxRequests, MaxWork int
	MaxBlobBytes         int64
	MaxDuration          time.Duration
}
type Receipt struct {
	Head                                                         Head
	Complete                                                     bool
	FilesIndexed, SkippedLarge, SkippedBinary, SkippedNonRegular int
	BytesIndexed                                                 int64
	Digest                                                       string
}
type Member struct {
	Path, BlobOID, SHA256, Language, Text string
	ByteSize                              int64
}
type Engine struct {
	db     *sql.DB
	head   Head
	limits Limits
	gen    string
}

func (e *Engine) Close() error { return e.db.Close() }

var ErrLimit = errors.New("manifest policy limit")
var ErrPressure = errors.New("manifest staging capacity exceeded")
var ErrIncomplete = errors.New("manifest is incomplete")

// DigestSeed is the digest of a complete empty member list. For nonempty
// manifests, fold DigestNext over every tuple in ascending bytewise path order.
func DigestSeed() string { return hashJSON("orgcode-members-v1") }

// DigestNext binds every tuple field, with text represented by its SHA-256.
func DigestNext(previous string, m Member) string {
	return hashJSON([]any{previous, m.Path, m.BlobOID, m.SHA256, m.ByteSize, m.Language})
}
