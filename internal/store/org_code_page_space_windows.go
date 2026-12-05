//go:build windows

package store

import (
	"errors"
	"golang.org/x/sys/windows"
	"path/filepath"
)

func checkOrgCodeArchiveSpace(archive string) error {
	p, e := windows.UTF16PtrFromString(filepath.Dir(archive))
	if e != nil {
		return e
	}
	var free uint64
	if e = windows.GetDiskFreeSpaceEx(p, &free, nil, nil); e != nil {
		return e
	}
	if free < 8<<30 {
		return errors.New("native archive file-page reserve reached")
	}
	return nil
}
