package cli

import "context"

func clonePortableStoreLegacy(ctx context.Context, remoteURL, dir string) error {
	if err := runGit(ctx, "", "clone", "--depth", "1", "--", remoteURL, dir); err != nil {
		return err
	}
	if err := markPortableStoreCheckout(dir); err != nil {
		return err
	}
	return removePortableSQLiteSidecars(dir)
}
