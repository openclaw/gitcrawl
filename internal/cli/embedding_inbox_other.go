//go:build !darwin && !linux

package cli

import "context"

func (*orgReleaseFence) withInboxDispatch(context.Context, func(context.Context) error) error {
	return errOrgFenceUnsupported
}
func (*orgReleaseFence) withInboxPurgeFence(context.Context, func(context.Context) error) error {
	return errOrgFenceUnsupported
}
