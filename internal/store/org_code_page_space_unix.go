//go:build !windows

package store

import (
	"errors"
	"golang.org/x/sys/unix"
	"path/filepath"
)

func checkOrgCodeArchiveSpace(archive string) error {
	var s unix.Statfs_t
	if err := unix.Statfs(filepath.Dir(archive), &s); err != nil {
		return err
	}
	if uint64(s.Bavail)*uint64(s.Bsize) < 8<<30 {
		return errors.New("native archive file-page reserve reached")
	}
	return nil
}
