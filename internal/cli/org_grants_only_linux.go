package cli

import (
	"errors"

	"golang.org/x/sys/unix"
)

func orgArchiveIdentity(path string) (string, error) {
	var st unix.Statx_t
	const required = unix.STATX_TYPE | unix.STATX_INO | unix.STATX_BTIME
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, required, &st); err != nil {
		return "", err
	}
	if st.Mask&required != required || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return "", errors.New("regular native archive with birth time required")
	}
	return orgArchiveDigest(unix.Mkdev(st.Dev_major, st.Dev_minor), st.Ino, st.Btime.Sec*1e9+int64(st.Btime.Nsec)), nil
}
