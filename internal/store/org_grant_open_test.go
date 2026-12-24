package store

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOrgGrantExistingOnlyOpenAndDurability(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "archive?#%.db")
	if st, err := OpenOrgGrantReader(ctx, path); err == nil {
		st.Close()
		t.Fatal("reader opened missing file")
	}
	if st, err := OpenOrgGrantWriter(ctx, path); err == nil {
		st.Close()
		t.Fatal("opened missing file")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("directory after opening a missing archive = %v, err = %v", entries, err)
	}
	src, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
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
