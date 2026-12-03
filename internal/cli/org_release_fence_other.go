//go:build !darwin && !linux

package cli

import (
	"context"
	"errors"
)

var errOrgFenceUnsupported = errors.New("organization grant publication requires Darwin or Linux flock and elapsed clock")

type orgReleaseFence struct{}

func openOrgReleaseFence(context.Context, string, *orgFencePin) (*orgReleaseFence, error) {
	return nil, errOrgFenceUnsupported
}
func (*orgReleaseFence) Pin() orgFencePin { return orgFencePin{} }
func (*orgReleaseFence) WithPublication(context.Context, func(context.Context) error) error {
	return errOrgFenceUnsupported
}
func (*orgReleaseFence) Validate() error { return errOrgFenceUnsupported }
func (*orgReleaseFence) Close() error    { return nil }
