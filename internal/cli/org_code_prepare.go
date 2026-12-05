package cli

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"github.com/openclaw/gitcrawl/internal/config"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
)

type orgLocalPreparation struct {
	repo   gh.OrgRepository
	head   gh.OrgCodeHead
	scope  string
	native orgcode.Head
}

func orgPreparationInput(ctx context.Context, s *store.Store, name, orgID, identity string) (orgLocalPreparation, time.Time, error) {
	var z orgLocalPreparation
	owner, _, ok := strings.Cut(name, "/")
	if !ok {
		return z, time.Time{}, errCoverage
	}
	tx, e := s.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return z, time.Time{}, e
	}
	defer tx.Rollback()
	var g orgPublicSnapshot
	found, e := coverageState(ctx, tx, "org_watch_public_v1:"+owner, coverageGrantBytes, &g)
	if e != nil {
		return z, time.Time{}, e
	}
	now := time.Now()
	at, ae := time.Parse(time.RFC3339Nano, g.Observed)
	expiry, xe := time.Parse(time.RFC3339Nano, g.Expires)
	if !found || ae != nil || xe != nil || g.Schema != "gitcrawl.org-public-grants.v1" || !g.Complete || g.OrgID != orgID || g.OrgLogin != owner || coverageID(g.Generation) == 0 || at.After(now) || !now.Before(expiry) || expiry.Sub(at) > orgFreshness || len(g.Repositories) > coverageRepoLimit {
		return z, time.Time{}, errors.New("no fresh native preparation grant")
	}
	ids, nodes, names := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var chosen orgBinding
	for _, v := range g.Repositories {
		org, slug, ok := strings.Cut(v.Name, "/")
		lower := strings.ToLower(v.Name)
		if !ok || org != owner || slug == "" || strings.Contains(slug, "/") || coverageID(v.ID) == 0 || v.Node == "" || v.Visibility != "public" || (v.Membership != "public_org" && v.Membership != "installation") || ids[v.ID] || nodes[v.Node] || names[lower] {
			return z, time.Time{}, errCoverage
		}
		ids[v.ID], nodes[v.Node], names[lower] = true, true, true
		if v.Name == name {
			chosen = v.orgBinding
		}
	}
	if chosen.ID == "" || store.IsIncumbentOrgCodeRepo(chosen.ID) {
		return z, time.Time{}, errors.New("no eligible peer binding")
	}
	var p orgCodeProgress
	found, e = coverageState(ctx, tx, "org_code_progress_v1:"+chosen.ID, coverageRecordBytes, &p)
	if e != nil {
		return z, time.Time{}, e
	}
	if !found || p.Repository != chosen || p.Head.Empty || !orgCacheOID(p.Head.Commit) || !orgCacheOID(p.Head.Tree) {
		return z, time.Time{}, errors.New("no source-observed peer head")
	}
	z.repo = gh.OrgRepository{ID: coverageID(chosen.ID), NodeID: chosen.Node, FullName: chosen.Name}
	z.head = p.Head
	z.native = orgcode.Head{RepoID: chosen.ID, NodeID: chosen.Node, FullName: chosen.Name, Branch: p.Head.Branch, Commit: p.Head.Commit, Tree: p.Head.Tree}
	z.scope = "public-org/" + orgID + "/" + identity
	return z, expiry, nil
}

func (a *App) prepareOrgCode(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("code prepare-org", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	seconds := fs.Int("seconds", 30, "bounded local processing time")
	org := fs.String("org-id", "252820863", "pinned GitHub organization ID")
	j := fs.Bool("json", false, "JSON result")
	if e := fs.Parse(normalizeCommandArgs(args, map[string]bool{"seconds": true, "org-id": true})); e != nil {
		return usageErr(e)
	}
	a.applyCommandJSON(*j)
	if fs.NArg() != 1 || *seconds < 1 || *seconds > 180 || coverageID(*org) == 0 {
		return usageErr(errors.New("code prepare-org needs an enrolled repository and 1–180 seconds"))
	}
	name := fs.Arg(0)
	if _, _, e := parseOwnerRepo(name); e != nil {
		return e
	}
	end := time.Now().Add(time.Duration(*seconds) * time.Second)
	ctx, finish := context.WithDeadline(ctx, end)
	defer finish()
	cfg, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return e
	}
	if cfg.Remote.Enabled() || !filepath.IsAbs(cfg.DBPath) || filepath.Clean(cfg.DBPath) != cfg.DBPath {
		return errors.New("native local archive required")
	}
	archive, e := filepath.EvalSymlinks(cfg.DBPath)
	if e != nil {
		return e
	}
	st, e := os.Stat(archive)
	if e != nil || !st.Mode().IsRegular() {
		return errors.New("regular native archive required")
	}
	_, portable, e := portableStoreRoot(ctx, archive)
	if e != nil || portable {
		return errors.New("portable/unknown archive refused")
	}
	identity, e := orgArchiveIdentity(archive)
	if e != nil {
		return e
	}
	sourceStore, e := store.OpenOrgGrantReader(ctx, archive)
	if e != nil {
		return e
	}
	defer sourceStore.Close()
	check := func() (orgLocalPreparation, time.Time, error) {
		currentPath, pathErr := filepath.EvalSymlinks(cfg.DBPath)
		if pathErr != nil || currentPath != archive {
			return orgLocalPreparation{}, time.Time{}, errors.New("configured native archive moved")
		}
		actual, e := orgArchiveIdentity(archive)
		if e != nil || actual != identity {
			return orgLocalPreparation{}, time.Time{}, errors.New("source archive identity changed")
		}
		binding, expiry, e := orgPreparationInput(ctx, sourceStore, name, *org, identity)
		currentPath, pathErr = filepath.EvalSymlinks(cfg.DBPath)
		if pathErr != nil || currentPath != archive {
			return orgLocalPreparation{}, time.Time{}, errors.New("configured native archive moved")
		}
		again, err := orgArchiveIdentity(archive)
		if err != nil || again != identity {
			return orgLocalPreparation{}, time.Time{}, errors.New("source archive identity changed")
		}
		return binding, expiry, e
	}
	source, _, e := check()
	if e != nil {
		return e
	}
	root := filepath.Join(cfg.CacheDir, "org-code-prepared-v1")
	ordinary := filepath.Join(cfg.CacheDir, "org-code-v1")
	// The ordinary archive stays read-only. Jobs working different repositories
	// share no staging database or runner lock. SQLite commits the resumable frame.
	engine, e := orgcode.OpenForGrantContext(ctx, root, source.scope, source.native, orgcode.PreparedLimits())
	if e != nil {
		return e
	}
	defer engine.Close()
	r, e := engine.Status(ctx)
	if e != nil {
		return e
	}
	var stats orgCodeTransfer
	for !r.Complete && time.Until(end) > 250*time.Millisecond {
		if e = ctx.Err(); e != nil {
			return e
		}
		cur, expiry, e := check()
		if e != nil {
			return e
		}
		if cur != source {
			return errors.New("source head or identity changed")
		}
		free, e := portableFreeBytes(root)
		if e != nil {
			return e
		}
		if free < 8<<30 {
			return errors.New("preparation filesystem reserve reached")
		}
		bound := min(2*time.Second, time.Until(end), time.Until(expiry))
		if bound < 250*time.Millisecond {
			break
		}
		turn, cancel := context.WithTimeout(ctx, bound)
		objects, ce := openOrgGitCache(turn, ordinary, source.repo, source.head, &stats)
		if ce != nil || objects == nil {
			cancel()
			if ce != nil {
				return ce
			}
			return errors.New("verified immutable Git cache unavailable for this head")
		}
		// Give Engine its own smaller deadline so completed units commit and resume.
		r, e = engine.StepLocalObjects(turn, objects, orgcode.Budget{MaxRequests: 16384, MaxWork: 16384, MaxBlobBytes: 64 << 20, MaxDuration: bound - 100*time.Millisecond})
		objects.close()
		cancel()
		if e != nil && !errors.Is(e, context.DeadlineExceeded) {
			return e
		}
		if e != nil {
			r, e = engine.Status(ctx)
			if e != nil {
				return e
			}
		}
	}
	current, expiry, e := check()
	if e != nil {
		return e
	}
	if current != source || ctx.Err() != nil || !time.Now().Before(expiry) {
		return errors.New("source head changed before receipt")
	}
	return a.writeOutput("org_code_prepare", map[string]any{"repository": name, "commit": source.head.Commit, "prepared": r.Complete, "files": r.FilesIndexed, "bytes": r.BytesIndexed, "digest": r.Digest}, true)
}

func (*orgGitCache) LocalGitObjects() {}
