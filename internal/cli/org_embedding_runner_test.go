//go:build darwin || linux

package cli

import (
	"context"
	"golang.org/x/sys/unix"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeModelOwnerKeepsOriginalRunner(t *testing.T) {
	dir := t.TempDir()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	f := &orgReleaseFence{dirFD: fd}
	path := filepath.Join(dir, "runner.lock")
	owner, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err = unix.Flock(int(owner.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	calls := 0
	run := func(context.Context) error { calls++; return nil }
	if e := f.withInboxPurgeFence(t.Context(), run); e == nil {
		t.Fatal("standalone receiver displaced active collector")
	}
	if e := f.withInboxPurgeFence(context.WithValue(t.Context(), nativeOrgRunnerKey{}, nativeOrgRunnerLease{file: owner, archive: f.archive}), run); e != nil || calls != 1 {
		t.Fatal("real owner could not run", e, calls)
	}
	other, err := os.OpenFile(filepath.Join(dir, "other"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if e := f.withInboxPurgeFence(context.WithValue(t.Context(), nativeOrgRunnerKey{}, nativeOrgRunnerLease{file: other, archive: f.archive}), run); e == nil || calls != 1 {
		t.Fatal("different descriptor passed")
	}
	if e := f.withInboxPurgeFence(t.Context(), run); e == nil {
		t.Fatal("owner relinquished exclusive lock")
	}
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if e := f.withInboxPurgeFence(context.WithValue(t.Context(), nativeOrgRunnerKey{}, nativeOrgRunnerLease{file: owner, archive: f.archive}), run); e == nil {
		t.Fatal("released runner reference reacquired ownership")
	}
	if e := f.withInboxPurgeFence(t.Context(), run); e != nil {
		t.Fatal("failed owner check took the lock", e)
	}
}
