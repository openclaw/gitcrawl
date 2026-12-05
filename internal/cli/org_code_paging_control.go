package cli

import (
	"context"
	"errors"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/store"
)

// The recovery artifact compiles this off while keeping the identical readers.
const nativeFilePageWrites = true

func (a *App) codePagingControl(ctx context.Context, args []string) error {
	if len(args) != 1 || (args[0] != "enable" && args[0] != "pause" && args[0] != "enable-input-proof") {
		return usageErr(errors.New("code paging takes enable, pause or enable-input-proof"))
	}
	cfg, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return e
	}
	if cfg.Remote.Enabled() {
		return errors.New("local native archive required")
	}
	_, portable, e := portableStoreRoot(ctx, cfg.DBPath)
	if e != nil || portable {
		return errors.New("portable or unknown source refused")
	}
	s, e := store.OpenWritableWithoutMigration(ctx, cfg.DBPath)
	if e != nil {
		return e
	}
	defer s.Close()
	if args[0] == "enable-input-proof" {
		e = s.EnableOrgInputProof(ctx)
	} else if args[0] == "enable" {
		if !nativeFilePageWrites {
			return errors.New("paused recovery build cannot enable file publication")
		}
		e = s.EnableOrgCodePaging(ctx)
	} else {
		e = s.PauseOrgCodePaging(ctx)
	}
	if e != nil {
		return e
	}
	return a.writeOutput("code_paging", map[string]any{"action": args[0]}, true)
}
