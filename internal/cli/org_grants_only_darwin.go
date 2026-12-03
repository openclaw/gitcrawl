package cli

import (
	"errors"

	"golang.org/x/sys/unix"
)

func orgArchiveIdentity(path string) (string, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return "", err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return "", errors.New("expected a regular native archive file")
	}
	return orgArchiveDigest(uint64(uint32(st.Dev)), st.Ino, st.Btim.Nano()), nil
}
