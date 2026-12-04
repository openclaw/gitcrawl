//go:build darwin || linux

package cli

import (
	"context"
	"errors"
	"golang.org/x/sys/unix"
	"time"
)

// An explicit, nonblocking model dispatch may occupy the same archive pin for
// at most three seconds. Neither acquisition handoff nor grant renewal is run.
func (f *orgReleaseFence) withInboxDispatch(ctx context.Context, fn func(context.Context) error) (err error) {
	if !f.mu.TryLock() {
		return errors.New("native inbox dispatch busy")
	}
	defer f.mu.Unlock()
	if f.lockFD < 0 {
		return errors.New("missing native dispatch fence")
	}
	if e := unix.Flock(f.lockFD, unix.LOCK_EX|unix.LOCK_NB); e != nil {
		return e
	}
	defer func() {
		if e := unix.Flock(f.lockFD, unix.LOCK_UN); e != nil {
			err = errors.Join(err, e, unix.Close(f.lockFD))
			f.lockFD = -1
		}
	}()
	pin, e := f.livePin()
	if e != nil {
		return e
	}
	if pin != f.pin {
		return errors.New("native inbox dispatch fence moved")
	}
	c, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	start, e := fenceElapsed()
	if e != nil {
		return e
	}
	return fn(withOrgCommitBudget(c, start, 3*time.Second, fenceElapsed))
}

// Purge, including the installed predecessor, cannot commit owner withdrawal
// while this shared lock is held. Never create, replace, stop or displace the
// native runner: if it is collecting, defer this paid attempt to an admitted gap.
func (f *orgReleaseFence) withInboxPurgeFence(ctx context.Context, fn func(context.Context) error) error {
	fd, e := unix.Openat(f.dirFD, "runner.lock", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if e != nil {
		return e
	}
	defer unix.Close(fd)
	if e = unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB); e != nil {
		return errors.New("native runner/purge owns dispatch window")
	}
	var a, b unix.Stat_t
	if e = unix.Fstat(fd, &a); e != nil {
		return e
	}
	if e = unix.Fstatat(f.dirFD, "runner.lock", &b, unix.AT_SYMLINK_NOFOLLOW); e != nil {
		return e
	}
	if !validOrgLock(&a) || !validOrgLock(&b) || a.Dev != b.Dev || a.Ino != b.Ino {
		return errors.New("native purge fence moved")
	}
	return fn(ctx)
}
