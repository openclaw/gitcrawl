//go:build !unix

package github

import (
	"context"
	"errors"
	"os"
)

const supportsAppQuota = false

func lockAppQuota(context.Context, *os.Root, string) (*os.File, error) {
	return nil, errors.New("shared GitHub App quota is unavailable on this platform")
}
