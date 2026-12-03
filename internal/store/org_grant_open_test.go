package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgGrantExistingOnlyOpenAndDurability(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "archive?#%.db")
	if st, err := OpenOrgGrantWriter(ctx, path); err == nil {
		st.Close()
		t.Fatal("opened missing file")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	src, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err = src.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	ro, err := OpenOrgGrantReader(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if _, err = ro.DB().Exec("CREATE TABLE forbidden(x)"); err == nil {
		t.Fatal("preflight writable")
	}
	enableDarwinFullFlush(t)
	rw, err := OpenOrgGrantWriter(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer rw.Close()
	if !rw.recordChecks {
		t.Fatal("did not detect split layout")
	}
	rw.DB().SetMaxIdleConns(0)
	for range 2 {
		var sync, fk int
		if err = rw.DB().QueryRow("PRAGMA synchronous").Scan(&sync); err != nil || sync < 2 {
			t.Fatal(sync, err)
		}
		if err = rw.DB().QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil || fk != 1 {
			t.Fatal(fk, err)
		}
		if err = rw.RequireOrgGrantWAL(ctx); err != nil {
			t.Fatal(err)
		}
		checkDarwinFlushPolicy(t, rw.DB())
	}
}
