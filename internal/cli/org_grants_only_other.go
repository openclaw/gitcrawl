//go:build !darwin && !linux

package cli

import "errors"

func orgArchiveIdentity(path string) (string, error) {
	return "", errors.New("native grants-only archive identity unsupported on this platform")
}
