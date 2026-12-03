package store

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
)

// OpenOrgGrantReader uses a genuine read-only connection (not immutable: an
// active WAL is part of the archive). Unlike a general reader, grants require
// the exact writer schema, even when an older archive would still be readable.
func OpenOrgGrantReader(ctx context.Context, path string) (*Store, error) {
	return openOrgGrantArchive(ctx, path, false)
}

// OpenOrgGrantWriter never provisions a DB, changes its permissions or asks
// SQLite to change its journal mode. Call only after read-only qualification.
func OpenOrgGrantWriter(ctx context.Context, path string) (*Store, error) {
	return openOrgGrantArchive(ctx, path, true)
}

func openOrgGrantArchive(ctx context.Context, path string, writable bool) (*Store, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, fmt.Errorf("organization archive requires a clean absolute path")
	}
	// The registered modernc driver runs the same per-connection durability
	// hook as Crawlkit; unlike Crawlkit.Open, mode=rw forbids file creation.
	u := url.URL{Scheme: "file", Path: path}
	q := url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(5000)", "foreign_keys(1)"}}
	if writable {
		q.Set("mode", "rw")
	} else {
		q.Add("_pragma", "query_only(1)")
	}
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	st := &Store{db: db, path: path}
	version, err := st.schemaVersion(ctx)
	if err == nil && version != schemaVersion {
		err = fmt.Errorf("database schema version %d differs from supported version %d", version, schemaVersion)
	}
	if err == nil && writable {
		err = st.RequireOrgGrantWAL(ctx)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if writable {
		st.detectRecordChecks(ctx)
	}
	return st, nil
}

// RequireOrgGrantWAL observes rather than converts a non-WAL archive.
func (s *Store) RequireOrgGrantWAL(ctx context.Context) error {
	var mode string
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return err
	}
	if !strings.EqualFold(mode, "wal") {
		return fmt.Errorf("organization archive requires existing WAL journal mode, got %s", mode)
	}
	return nil
}
