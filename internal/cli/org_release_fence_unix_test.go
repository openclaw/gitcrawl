//go:build darwin || linux

package cli

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func fenceFixture(t *testing.T) string {
	t.Helper()
	archive := filepath.Join(t.TempDir(), "archive.sqlite")
	if err := os.WriteFile(archive, []byte("unchanged"), 0600); err != nil {
		t.Fatal(err)
	}
	return archive
}
func testFence(t *testing.T, archive string) *orgReleaseFence {
	t.Helper()
	f, err := openOrgReleaseFence(t.Context(), archive, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestOrgReleaseFenceBootstrap(t *testing.T) {
	archive := fenceFixture(t)
	name := archive + orgFenceSuffix
	prior := orgFencePin{orgFenceContract, "0", "0"}
	if f, err := openOrgReleaseFence(t.Context(), archive, &prior); err == nil {
		_ = f.Close()
		t.Fatal("missing enrolled fence recreated")
	}
	if _, err := os.Lstat(name); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	f := testFence(t, archive)
	pin := f.Pin()
	if pin.Contract != "gitcrawl.org-public-grants-flock.v1" || pin.Ino == "" || pin.Dev == "" {
		t.Fatal(pin)
	}
	if err := os.WriteFile(name, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, p := range []*orgFencePin{nil, &pin} {
		next, err := openOrgReleaseFence(t.Context(), archive, p)
		if err != nil {
			t.Fatal(err)
		}
		if next.Pin() != pin {
			t.Fatal(next.Pin())
		}
		if err = next.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if next, err := openOrgReleaseFence(t.Context(), archive, &prior); err == nil {
		_ = next.Close()
		t.Fatal("accepted changed enrollment")
	}
	for path, want := range map[string]string{name: "preserve", archive: "unchanged"} {
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Fatalf("%s %s %v", path, got, err)
		}
	}
}

func TestOrgReleaseFenceRefusesInvalidPaths(t *testing.T) {
	for _, kind := range []string{"relative", "missing archive", "linked archive", "symlink archive", "writable archive", "directory alias", "writable directory", "writable ancestor", "lock symlink", "linked lock", "readable lock", "fifo lock", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			a := fenceFixture(t)
			name := a + orgFenceSuffix
			ctx := t.Context()
			var err error
			exists := false
			switch kind {
			case "relative":
				a = "archive.sqlite"
			case "missing archive":
				err = os.Remove(a)
			case "linked archive":
				err = os.Link(a, a+".link")
			case "symlink archive":
				err = os.Symlink(a, a+".alias")
				a += ".alias"
			case "writable archive":
				err = os.Chmod(a, 0666)
			case "directory alias":
				alias := filepath.Join(t.TempDir(), "alias")
				err = os.Symlink(filepath.Dir(a), alias)
				a = filepath.Join(alias, filepath.Base(a))
			case "writable directory":
				err = os.Chmod(filepath.Dir(a), 0777)
			case "writable ancestor":
				parent := filepath.Dir(a)
				nested := filepath.Join(parent, "nested")
				if err = os.Mkdir(nested, 0700); err != nil {
					t.Fatal(err)
				}
				moved := filepath.Join(nested, filepath.Base(a))
				if err = os.Rename(a, moved); err != nil {
					t.Fatal(err)
				}
				a = moved
				name = a + orgFenceSuffix
				err = os.Chmod(parent, 0777)
			case "lock symlink":
				err = os.Symlink(a, name)
				exists = true
			case "linked lock":
				err = os.Link(a, name)
				exists = true
			case "readable lock":
				err = os.WriteFile(name, []byte("x"), 0600)
				if err == nil {
					err = os.Chmod(name, 0644)
				}
				exists = true
			case "fifo lock":
				err = unix.Mkfifo(name, 0600)
				exists = true
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if err != nil {
				t.Fatal(err)
			}
			if f, err := openOrgReleaseFence(ctx, a, nil); err == nil {
				_ = f.Close()
				t.Fatal("unsafe fence accepted")
			}
			if !exists {
				if _, err = os.Lstat(name); !os.IsNotExist(err) {
					t.Fatal("unexpected lock creation", err)
				}
			}
		})
	}
}

// An independent reader process owns the flock (no inherited publisher FD).

func TestOrgReleaseFenceReaderChild(t *testing.T) {
	name := os.Getenv("GITCRAWL_TEST_ORG_FENCE_SH")
	if name == "" {
		t.Skip("subprocess only")
	}
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	if err = unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stdout.WriteString("held\n"); err != nil {
		t.Fatal(err)
	}
	var ack [1]byte
	if _, err = os.Stdin.Read(ack[:]); err != nil || ack[0] != 'A' {
		t.Fatal("missing ACK", err)
	}
}

func TestOrgReleaseFenceWithdraw(t *testing.T) {
	for _, kind := range []string{"ack", "death"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			a := fenceFixture(t)
			f := testFence(t, a)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestOrgReleaseFenceReaderChild$")
			cmd.Env = append(os.Environ(), "GITCRAWL_TEST_ORG_FENCE_SH="+a+orgFenceSuffix)
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = os.Stderr
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			if held, e := bufio.NewReader(out).ReadString('\n'); e != nil || held != "held\n" {
				t.Fatal(held, e)
			}
			// A deadline while SH is held must not call even a withdrawal callback.
			short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			if err = f.WithPublication(short, func(context.Context) error { t.Fatal("published with active reader"); return nil }); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			entered := make(chan time.Time, 1)
			finished := make(chan error, 1)
			sentinel := errors.New("publication rejected")
			go func() {
				finished <- f.WithPublication(t.Context(), func(c context.Context) error {
					if _, ok := c.Deadline(); !ok {
						return errors.New("unbounded callback")
					}
					fd, e := unix.Open(a+orgFenceSuffix, unix.O_RDONLY, 0)
					if e != nil {
						return e
					}
					defer unix.Close(fd)
					if e = unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB); !errors.Is(e, unix.EWOULDBLOCK) {
						return errors.New("publisher lacks exclusive lock")
					}
					entered <- time.Now()
					return sentinel
				})
			}()
			select {
			case <-entered:
				t.Fatal("premature withdrawal")
			case e := <-finished:
				t.Fatal(e)
			case <-time.After(125 * time.Millisecond):
			}
			release := time.Now()
			dispatchExpiry := release.Add(800 * time.Millisecond)
			if kind == "ack" {
				_, err = in.Write([]byte("A"))
			} else {
				err = cmd.Process.Kill()
			}
			if err != nil {
				t.Fatal(err)
			}
			err = cmd.Wait()
			if (err == nil) != (kind == "ack") {
				t.Fatal(err)
			}
			select {
			case err = <-finished:
				if !errors.Is(err, sentinel) {
					t.Fatal(err)
				}
			case <-time.After(8 * time.Second):
				t.Fatal("publication never finished")
			}
			at := <-entered
			if at.Sub(release) < 2*time.Second || at.Before(dispatchExpiry) {
				t.Fatalf("coast %v after %s", at.Sub(release), kind)
			}
			// Error from the synchronous transaction must not strand the lock.
			fd, err := unix.Open(a+orgFenceSuffix, unix.O_RDONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(fd)
			if err = unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOrgReleaseFenceRefusesChangedIdentity(t *testing.T) {
	for _, suffix := range []string{"", orgFenceSuffix} {
		t.Run("replace"+suffix, func(t *testing.T) {
			t.Parallel()
			a := fenceFixture(t)
			f := testFence(t, a)
			path := a + suffix
			if err := os.Rename(path, path+".old"); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("replacement"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := f.WithPublication(t.Context(), func(context.Context) error { t.Fatal("published after replacement"); return nil }); err == nil {
				t.Fatal("missing replacement error")
			}
		})
	}
}

func TestOrgReleaseFenceDeadlineDuringCoast(t *testing.T) {
	a := fenceFixture(t)
	f := testFence(t, a)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if err := f.WithPublication(ctx, func(context.Context) error { t.Fatal("published after deadline"); return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.WithPublication(t.Context(), func(context.Context) error { t.Fatal("published on closed descriptor"); return nil }); err == nil {
		t.Fatal("missing close error")
	}
}
