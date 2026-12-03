//go:build darwin || linux

package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	orgFenceSuffix = ".org-public-grants.lock"
	orgFenceCoast  = 2 * time.Second
	orgFenceWait   = 5 * time.Second // acquisition only; never counts toward coast
	orgFenceCommit = 5 * time.Second
	orgFencePoll   = 25 * time.Millisecond
)

type orgReleaseFence struct {
	mu            sync.Mutex // flock is per open file description, not per goroutine
	dirFD, lockFD int
	archive, base string
	archivePin    orgFencePin
	pin           orgFencePin
}

func fencePin(s *unix.Stat_t) orgFencePin {
	return orgFencePin{orgFenceContract, strconv.FormatUint(orgFenceDevice(s), 10), strconv.FormatUint(uint64(s.Ino), 10)}
}

// A safe leaf directory beneath a replaceable ancestor is not a stable name.
// Walk from root, allowing protected system aliases (e.g. /var on Darwin)
// and sticky temp roots, but never traverse a component owned by another user.
func verifyOrgFenceParents(dir string) error {
	for hops := 0; hops <= 8; hops++ {
		prefix := "/"
		parts := strings.Split(strings.TrimPrefix(dir, "/"), "/")
		resolved := true
		for i, part := range parts {
			prefix = filepath.Join(prefix, part)
			var st unix.Stat_t
			if err := unix.Lstat(prefix, &st); err != nil {
				return err
			}
			if st.Uid != 0 && st.Uid != uint32(os.Geteuid()) {
				return errors.New("untrusted organization archive path owner")
			}
			if st.Mode&unix.S_IFMT == unix.S_IFLNK {
				target, err := os.Readlink(prefix)
				if err != nil {
					return err
				}
				if target != filepath.Clean(target) || strings.Contains("/"+target+"/", "/../") {
					return errors.New("unsafe organization archive directory alias")
				}
				if !filepath.IsAbs(target) {
					target = filepath.Join(filepath.Dir(prefix), target)
				}
				dir = filepath.Join(target, filepath.Join(parts[i+1:]...))
				resolved = false
				break
			}
			if st.Mode&unix.S_IFMT != unix.S_IFDIR || (st.Mode&0022 != 0 && st.Mode&unix.S_ISVTX == 0) {
				return errors.New("replaceable organization archive path")
			}
		}
		if resolved {
			return nil
		}
	}
	return errors.New("excessive organization archive path aliases")
}

func validOrgLock(s *unix.Stat_t) bool {
	return s.Mode&unix.S_IFMT == unix.S_IFREG && s.Mode&07777 == 0600 && s.Uid == uint32(os.Geteuid()) && s.Nlink == 1
}

func (f *orgReleaseFence) verifyArchive() (orgFencePin, error) {
	if err := verifyOrgFenceParents(filepath.Dir(f.archive)); err != nil {
		return orgFencePin{}, err
	}
	var d, live, a unix.Stat_t
	if err := unix.Fstat(f.dirFD, &d); err != nil {
		return orgFencePin{}, err
	}
	if err := unix.Lstat(filepath.Dir(f.archive), &live); err != nil {
		return orgFencePin{}, err
	}
	if d.Dev != live.Dev || d.Ino != live.Ino || d.Mode&unix.S_IFMT != unix.S_IFDIR || d.Uid != uint32(os.Geteuid()) || d.Mode&0022 != 0 {
		return orgFencePin{}, errors.New("unsafe or changed organization archive directory")
	}
	// Never open and close the SQLite file here: doing so can drop the process's SQLite POSIX record locks.
	if err := unix.Fstatat(f.dirFD, f.base, &a, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return orgFencePin{}, err
	}
	if a.Mode&unix.S_IFMT != unix.S_IFREG || a.Uid != uint32(os.Geteuid()) || a.Mode&0022 != 0 || a.Nlink != 1 {
		return orgFencePin{}, errors.New("unsafe organization archive")
	}
	return fencePin(&a), nil
}

func (f *orgReleaseFence) livePin() (orgFencePin, error) {
	a, err := f.verifyArchive()
	if err != nil {
		return orgFencePin{}, err
	}
	if a != f.archivePin {
		return orgFencePin{}, errors.New("organization archive identity changed")
	}
	var s, live unix.Stat_t
	if err = unix.Fstat(f.lockFD, &s); err != nil {
		return orgFencePin{}, err
	}
	if err = unix.Lstat(f.archive+orgFenceSuffix, &live); err != nil {
		return orgFencePin{}, err
	}
	if !validOrgLock(&s) || !validOrgLock(&live) || s.Dev != live.Dev || s.Ino != live.Ino {
		return orgFencePin{}, errors.New("unsafe or changed organization release fence")
	}
	return fencePin(&s), nil
}

// Go's local monotonic deadline may pause during host sleep. Do not dispatch a
// callback after the wall deadline either, even if its timer hasn't fired yet.
func fenceContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Round(0).Before(d.Round(0)) {
		return context.DeadlineExceeded
	}
	return nil
}

func openOrgReleaseFence(ctx context.Context, archive string, prior *orgFencePin) (*orgReleaseFence, error) {
	if err := fenceContextErr(ctx); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(archive) || archive != filepath.Clean(archive) {
		return nil, errors.New("organization archive requires a clean absolute path")
	}
	flags := unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	d, err := unix.Open(filepath.Dir(archive), flags|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	f := &orgReleaseFence{dirFD: d, lockFD: -1, archive: archive, base: filepath.Base(archive)}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()
	f.archivePin, err = f.verifyArchive()
	if err != nil {
		return nil, err
	}
	name := f.base + orgFenceSuffix
	var pre unix.Stat_t
	err = unix.Fstatat(d, name, &pre, unix.AT_SYMLINK_NOFOLLOW)
	var fd int
	existed := err == nil
	if existed {
		if !validOrgLock(&pre) || (prior != nil && fencePin(&pre) != *prior) {
			return nil, errors.New("invalid organization fence before open")
		}
		// Never recreate a disappearing inode.
		fd, err = unix.Openat(d, name, flags, 0)
		if err != nil {
			return nil, err
		}
	}
	if errors.Is(err, unix.ENOENT) && prior == nil {
		if err = fenceContextErr(ctx); err != nil {
			return nil, err
		}
		// Only a genuinely missing inode can be bootstrapped. Never chmod, truncate, unlink or replace an existing file.
		fd, err = unix.Openat(d, name, flags|unix.O_CREAT|unix.O_EXCL, 0600)
	}
	if err != nil {
		return nil, err
	}
	f.lockFD = fd
	f.pin, err = f.livePin()
	if err != nil {
		return nil, err
	}
	if (existed && f.pin != fencePin(&pre)) || (prior != nil && f.pin != *prior) {
		return nil, errors.New("organization release fence does not match enrollment pin")
	}
	ok = true
	return f, nil
}

func (f *orgReleaseFence) Pin() orgFencePin { return f.pin }
func (f *orgReleaseFence) Validate() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, e := f.livePin()
	if e == nil && p != f.pin {
		return errors.New("organization dispatch fence pin changed")
	}
	return e
}

func fenceElapsed() (time.Duration, error) {
	var ts unix.Timespec
	err := unix.ClockGettime(orgFenceClock, &ts)
	return time.Duration(ts.Nano()), err
}

func fenceSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return fenceContextErr(ctx)
	case <-t.C:
		return nil
	}
}

func (f *orgReleaseFence) WithPublication(ctx context.Context, publish func(context.Context) error) (result error) {
	if !f.mu.TryLock() {
		return errors.New("organization release fence busy")
	}
	defer f.mu.Unlock()
	if f.lockFD < 0 || publish == nil {
		return errors.New("organization release fence unavailable")
	}
	start, err := fenceElapsed()
	if err != nil {
		return err
	}
	// Bound total time to dispatch (including suspension), independently of
	// Go's possibly suspend-exclusive parent timer and wall-clock corrections.
	budget := orgFenceWait + orgFenceCoast + orgFenceCommit
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline))
	}
	last := start
	for {
		if err = fenceContextErr(ctx); err != nil {
			return err
		}
		now, e := fenceElapsed()
		if e != nil {
			return e
		}
		if now-start >= budget {
			return context.DeadlineExceeded
		}
		if now < last || now-start >= orgFenceWait {
			return errors.New("organization release fence acquisition expired")
		}
		last = now
		err = unix.Flock(f.lockFD, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			return err
		}
		if err = fenceSleep(ctx, orgFencePoll); err != nil {
			return err
		}
	}
	defer func() {
		if e := unix.Flock(f.lockFD, unix.LOCK_UN); e != nil {
			// Do not reuse a descriptor with uncertain lock state. An unlock error does not imply a committed callback rolled back.
			result = errors.Join(result, fmt.Errorf("release organization fence (does not undo publication): %w", e), unix.Close(f.lockFD))
			f.lockFD = -1
		}
	}()
	acquired, err := fenceElapsed()
	if err != nil {
		return err
	}
	if acquired < last || acquired-start >= orgFenceWait {
		return errors.New("organization release fence acquisition expired")
	}
	last = acquired
	for {
		if err = fenceContextErr(ctx); err != nil {
			return err
		}
		now, e := fenceElapsed()
		if e != nil {
			return e
		}
		if now-start >= budget {
			return context.DeadlineExceeded
		}
		if now < last {
			return errors.New("organization fence elapsed clock regressed")
		}
		last = now
		remaining := orgFenceCoast - (now - acquired)
		if remaining <= 0 {
			break
		}
		if err = fenceSleep(ctx, min(remaining, orgFencePoll)); err != nil {
			return err
		}
	}
	pin, err := f.livePin()
	if err != nil {
		return err
	}
	if pin != f.pin {
		return errors.New("organization release fence identity changed")
	}
	// Publication must perform and finish its SQLite transaction synchronously using this context. Never release on timeout while work is still executing.
	now, err := fenceElapsed()
	if err != nil {
		return err
	}
	if now < last {
		return errors.New("organization fence elapsed clock regressed")
	}
	if now-start >= budget {
		return context.DeadlineExceeded
	}
	commitBudget := min(orgFenceCommit, budget-(now-start))
	commit, cancel := context.WithTimeout(ctx, commitBudget)
	defer cancel()
	if err = fenceContextErr(commit); err != nil {
		return err
	}
	return publish(withOrgCommitBudget(commit, now, commitBudget, fenceElapsed))
}

func (f *orgReleaseFence) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var err error
	if f.lockFD >= 0 {
		err = unix.Close(f.lockFD)
		f.lockFD = -1
	}
	if f.dirFD >= 0 {
		err = errors.Join(err, unix.Close(f.dirFD))
		f.dirFD = -1
	}
	return err
}
