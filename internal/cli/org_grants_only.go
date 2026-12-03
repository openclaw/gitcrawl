package cli

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Match Clawmmunity gitArchiveIdentity: SHA-256 of the canonical JSON array
// of three decimal strings, using the native filesystem birth time (not ctime).
func orgArchiveDigest(dev, ino uint64, birthNs int64) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf(`["%d","%d","%d"]`, dev, ino, birthNs))))
}

// Narrow input surface: this operation accepts only a complete directory census,
// not clients for history, actor enrichment, code, reviews or embeddings.
type orgGrantCensus func(context.Context, config.Config, *orgWatch) ([]gh.OrgRepository, map[int64]bool, error)

func (a *App) discoverOrgGrants(ctx context.Context, cfg config.Config, w *orgWatch) ([]gh.OrgRepository, map[int64]bool, error) {
	scoped, err := a.orgCredentialContext(ctx)
	if err != nil {
		return nil, nil, err
	}
	c, err := a.analyticsClient(scoped, cfg)
	if err != nil {
		return nil, nil, err
	}
	rows, members, _, _, err := c.OrgCandidates(catalogContext(gh.WithOrgID(scoped, w.orgID), w), w.org)
	if err != nil {
		a.reportOrgCensusFailure(w, err)
		return nil, nil, &analyticsCommandError{cause: err}
	}
	w.catalogBudget.traversed = true
	return rows, members, nil
}

// Called only with the existing nonblocking runner ownership lock. Unlike
// openLocalRuntime, this maintenance path neither provisions nor migrates.
func (a *App) runOrgGrantsOnly(ctx context.Context, cfg config.Config, w *orgWatch, census orgGrantCensus) error {
	if cfg.Remote.Enabled() {
		return errors.New("--org-grants-only requires a native local archive")
	}
	if _, portable, err := portableStoreRoot(ctx, cfg.DBPath); err != nil {
		return err
	} else if portable {
		return errors.New("--org-grants-only refuses portable archives")
	}
	identity, err := orgArchiveIdentity(cfg.DBPath)
	if err != nil {
		return err
	}
	sameArchive := func() error {
		current, e := orgArchiveIdentity(cfg.DBPath)
		if e != nil {
			return e
		}
		if current != identity {
			return errors.New("archive identity changed during grant publication")
		}
		return nil
	}
	if err = w.prepareOrgGrantFence(ctx, cfg.DBPath, sameArchive); err != nil {
		return err
	}
	defer w.fence.Close()
	if err = sameArchive(); err != nil {
		return err
	}
	s, err := store.OpenOrgGrantWriter(ctx, cfg.DBPath)
	if err != nil {
		return err
	}
	defer s.Close()
	if err = sameArchive(); err != nil {
		return err
	}
	if err = w.fence.Validate(); err != nil {
		return err
	}
	at := time.Now()
	deny := func(cause error) error {
		stamp := at.UTC().Format(time.RFC3339Nano)
		return errors.Join(cause, w.storeSnapshot(ctx, s, orgPublicSnapshot{Observed: stamp, Expires: stamp, Repositories: []orgGrant{}}))
	}
	key := "org_watch_census_not_before_v1:" + w.org
	until, err := orgNotBefore(ctx, s, key)
	if err != nil {
		return deny(err)
	}
	if at.Before(until) {
		return deny(errors.New("organization census rate-limit wait"))
	}
	rows, members, err := census(ctx, cfg, w)
	if err != nil {
		var saveErr error
		if next := gh.OrgRetryAt(err, time.Now()); next.After(time.Now()) {
			saveErr = s.SetAnalyticsState(ctx, key, next.UTC().Format(time.RFC3339Nano))
		}
		return deny(errors.Join(err, saveErr))
	}
	if time.Since(at) >= orgFreshness {
		return deny(errors.New("organization census expired"))
	}
	w.installed = members
	if _, err = w.reconcile(ctx, s, rows, at); err != nil {
		return err
	}
	// The single-shot command has no parallel workers: current is the exact
	// snapshot whose SQLite commit completed under this invocation's fence.
	v := w.current
	if err = sameArchive(); err != nil {
		return err
	}
	pin := w.fence.Pin()
	return a.writeOutput("org_grants_only", map[string]any{
		"schema": v.Schema, "complete": v.Complete, "org_login": v.OrgLogin, "org_id": v.OrgID,
		"observed_at": v.Observed, "expires_at": v.Expires, "generation": v.Generation,
		"granted_repositories": len(v.Repositories), "acquisition_dispatches": 0, "catalog_quota": w.catalogBudget.summary(),
		"archive_identity": identity, "dispatch_contract": pin.Contract,
		"dispatch_lock_dev": pin.Dev, "dispatch_lock_ino": pin.Ino,
	}, false)
}

// Qualify using only a reader before opening the existing database for writes.
func (w *orgWatch) prepareOrgGrantFence(ctx context.Context, path string, sameArchive func() error) error {
	reader, err := store.OpenOrgGrantReader(ctx, path)
	if err != nil {
		return err
	}
	defer reader.Close()
	if _, err = retainedPrimary(ctx, reader, w.primary); err != nil {
		return fmt.Errorf("verify existing primary in grants-only archive: %w", err)
	}
	if err = reader.RequireOrgGrantWAL(ctx); err != nil {
		return err
	}
	if err = sameArchive(); err != nil {
		return err
	}
	// Validate the stored pin against the live archive and lock. Bootstrap a
	// missing dispatch fence only after the archive qualifies read-only.
	return w.prepareReleaseFence(ctx, reader)
}
