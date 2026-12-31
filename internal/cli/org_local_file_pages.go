package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"sort"
	"strconv"
	"time"
)

type localFileCandidate struct {
	repo     gh.OrgRepository
	local    int64
	progress orgCodeProgress
	id       string
}

func (a *App) nativeLocalFileWorker(lifetime context.Context, s *store.Store, w *orgWatch) {
	lease, ok := lifetime.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease)
	if !ok || lease.file == nil || lease.store != s || lease.archive != s.Path() || s.DB().Stats().MaxOpenConnections != 1 || !nativeFilePageWrites || w.codeRoot == "" {
		return
	}
	reported := map[string]bool{}
	retirementFirst := true
	for lifetime.Err() == nil {
		delay := time.Second
		var stageCtx context.Context
		stop := func() {}
		window, ok := w.nativeModelWindow()
		if ok && time.Until(window.due.Add(-orgPrimaryMargin)) >= orgMinTurnWindow {
			stageCtx, stop = context.WithTimeout(context.WithValue(window.ctx, nativeLiveModelKey{}, w), min(8*time.Second, time.Until(window.due.Add(-orgPrimaryMargin))))
		}
		if s.DB().Stats().InUse == 0 {
			worked, retired, e := a.advanceLocalFileTurn(lifetime, stageCtx, s, w, nativeModelRows(w), reported, retirementFirst)
			// Failed work yields to the other lane on its next opportunity.
			retirementFirst = !retired
			if e == nil && worked {
				delay = 20 * time.Millisecond
			}
		} else {
			delay = 30 * time.Millisecond
		}
		stop()
		timer := time.NewTimer(delay)
		select {
		case <-lifetime.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// Share the existing local writer between incoming pages and retired pages.
// Retirement cannot depend on infrequent authenticated head checks while this
// worker can stage an entire successor in otherwise idle source windows.
func (a *App) advanceLocalFileTurn(ctx, stageCtx context.Context, s *store.Store, w *orgWatch, live []gh.OrgRepository, reported map[string]bool, retirementFirst bool) (worked, retired bool, err error) {
	for _, cleanup := range []bool{retirementFirst, !retirementFirst} {
		if ctx.Err() != nil || s.DB().Stats().InUse != 0 {
			return false, false, ctx.Err()
		}
		if cleanup {
			turn, stop := context.WithTimeout(ctx, 2*time.Second)
			worked, err = a.advanceLocalRetiredCodePage(turn, s, w)
			stop()
		} else {
			if stageCtx == nil {
				continue
			}
			worked, err = a.advanceLocalFilePages(stageCtx, s, w, live, reported)
		}
		if err != nil || worked {
			return worked, cleanup, err
		}
	}
	return false, false, nil
}

func (a *App) advanceLocalRetiredCodePage(ctx context.Context, s *store.Store, w *orgWatch) (bool, error) {
	mode, err := s.AnalyticsState(ctx, store.OrgCodePagingMode)
	if err != nil || mode != "enabled" {
		return false, err
	}
	rows, err := s.DB().QueryContext(ctx, `select distinct r.id,r.github_repo_id from code_snapshots c join repositories r on r.id=c.repo_id where c.source_root=? order by r.id`, store.OrgCodeRetiredRoot)
	if err != nil {
		return false, err
	}
	var candidates []int64
	for rows.Next() {
		var local int64
		var id string
		if err = rows.Scan(&local, &id); err != nil {
			rows.Close()
			return false, err
		}
		if !store.IsIncumbentOrgCodeRepo(id) {
			candidates = append(candidates, local)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(candidates) == 0 {
		return false, err
	}
	key := "org_local_file_retired_last_v1:" + w.org
	raw, err := s.AnalyticsState(ctx, key)
	if err != nil {
		return false, err
	}
	var last int64
	if raw != "" {
		last, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return false, err
		}
	}
	i := sort.Search(len(candidates), func(i int) bool { return candidates[i] > last })
	c := candidates[i%len(candidates)]
	// Deleting FTS rows also writes WAL pages. Keep the authenticated lane's
	// existing archive reserve rather than treating deletion as free work.
	free, err := portableFreeBytes(filepath.Dir(s.Path()))
	if err != nil || free < 8<<30 {
		return false, err
	}
	// This is native disposal of already retired derived rows. It does not
	// acquire, publish or serve content and must continue when provider history
	// is incomplete. Staging still uses its separate live grant/window context.
	// Advance the attempted rotation even if a damaged predecessor refuses.
	if err := s.SetAnalyticsState(ctx, key, strconv.FormatInt(c, 10)); err != nil {
		return false, err
	}
	_, err = s.PruneRetiredCodePage(ctx, c)
	return err == nil, err
}

func (a *App) advanceLocalFilePages(ctx context.Context, s *store.Store, w *orgWatch, live []gh.OrgRepository, reported map[string]bool) (bool, error) {
	mode, e := s.AnalyticsState(ctx, store.OrgCodePagingMode)
	if e != nil || mode != "enabled" || len(live) == 0 {
		return false, e
	}
	liveBy := map[string]gh.OrgRepository{}
	for _, r := range live {
		liveBy[strconv.FormatInt(r.ID, 10)] = r
	}
	rows, e := s.DB().QueryContext(ctx, `select r.id,r.github_repo_id,p.value,coalesce(m.value,''),coalesce(x.value,'') from analytics_collection_state p join repositories r on r.github_repo_id=substr(p.name,length('org_code_progress_v1:')+1) left join analytics_collection_state m on m.name='org_code_manifest_v1:'||r.github_repo_id left join analytics_collection_state x on x.name='org_code_page_v1:'||r.github_repo_id where p.name glob 'org_code_progress_v1:*' `)
	if e != nil {
		return false, e
	}
	var candidates []localFileCandidate
	failed := map[string]bool{}
	for rows.Next() {
		var c localFileCandidate
		var val, manifest, cursor string
		if e = rows.Scan(&c.local, &c.id, &val, &manifest, &cursor); e != nil {
			rows.Close()
			return false, e
		}
		r, ok := liveBy[c.id]
		if !ok || store.IsIncumbentOrgCodeRepo(c.id) {
			continue
		}
		var m struct {
			Commit string `json:"commit"`
			Branch string `json:"branch"`
		}
		var x struct {
			Head             struct{ Commit, Branch string }
			Digest, Manifest string
		}
		if json.Unmarshal([]byte(val), &c.progress) != nil || manifest != "" && json.Unmarshal([]byte(manifest), &m) != nil || cursor != "" && json.Unmarshal([]byte(cursor), &x) != nil {
			failed[c.id] = true
			continue
		}
		h := c.progress.Head
		// A completed prior stage must be assessed by the authenticated stage
		// owner before replacing it with pages for a newer observed head.
		if x.Digest != "" && x.Digest == x.Manifest && x.Head.Commit != h.Commit {
			continue
		}
		if (c.progress.Status != "staging" && c.progress.Status != "ready") || c.progress.Observed.IsZero() || c.progress.Observed.After(time.Now()) || time.Since(c.progress.Observed) >= orgCodeRefresh || (m.Commit == h.Commit && m.Branch == h.Branch) || (x.Head.Commit == h.Commit && x.Head.Branch == h.Branch && x.Digest != "" && x.Digest == x.Manifest) {
			continue
		}
		if c.progress.Repository != binding(r) || c.progress.Head.Empty || !coverageHead(c.progress.Head) {
			continue
		}
		c.repo = r
		candidates = append(candidates, c)
	}
	e = rows.Err()
	rows.Close()
	if e == nil {
		for id := range failed {
			if !reported[id] {
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_file_checkpoint_invalid", "repository_id": id})
				reported[id] = true
			}
		}
		for id := range reported {
			if !failed[id] {
				delete(reported, id)
			}
		}
	}
	if e != nil || len(candidates) == 0 {
		return false, e
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].repo.ID < candidates[j].repo.ID })
	key := "org_local_file_pages_last_v1:" + w.org
	mark, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return false, e
	}
	var last int64
	if mark != "" {
		last, e = strconv.ParseInt(mark, 10, 64)
		if e != nil {
			return false, e
		}
	}
	start := sort.Search(len(candidates), func(i int) bool { return candidates[i].repo.ID > last })
	root := filepath.Join(filepath.Dir(w.codeRoot), "org-code-prepared-v1")
	scope := "public-org/" + strconv.FormatInt(w.orgID, 10) + "/" + w.archiveIdentity
	for i := 0; i < len(candidates); i++ {
		if ctx.Err() != nil || s.DB().Stats().InUse != 0 {
			return false, ctx.Err()
		}
		c := candidates[(start+i)%len(candidates)]
		h := c.progress.Head
		head := orgcode.Head{RepoID: c.id, NodeID: c.repo.NodeID, FullName: c.repo.FullName, Commit: h.Commit, Branch: h.Branch, Tree: h.Tree}
		eng, err := orgcode.OpenCompletePrepared(ctx, root, scope, head)
		if err != nil || eng == nil {
			continue
		}
		seal, err := eng.Status(ctx)
		if err != nil || !seal.Complete {
			eng.Close()
			continue
		}
		p := store.OrgCodePublication{ObservedHeadTTL: orgCodeRefresh, OrgLogin: w.org, OrgID: strconv.FormatInt(w.orgID, 10), LocalRepoID: c.local, SourceTime: c.progress.Observed, Manifest: seal}
		if e = s.SetAnalyticsState(ctx, key, c.id); e != nil {
			eng.Close()
			return false, e
		}
		var page store.OrgPageResult
		// One source transaction at a time on the original one-connection Store.
		// No GitHub transport, promotion or extra writer is available in this lane.
		err = withLiveModelGrant(ctx, store.InboxPolicy{OrgID: p.OrgID, ProviderID: c.id, NodeID: c.repo.NodeID, Repository: c.repo.FullName}, func(bound context.Context) error {
			raw, err := s.AnalyticsState(bound, "org_code_progress_v1:"+c.id)
			if err != nil {
				return err
			}
			var current orgCodeProgress
			if json.Unmarshal([]byte(raw), &current) != nil || current.Repository != c.progress.Repository || current.Head != h {
				return errors.New("file source changed before local page")
			}
			page, err = s.StageOrgCodePage(bound, p, eng.IterateAfter)
			return err
		})
		eng.Close()
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) || errors.Is(err, store.ErrOrgCodePageMoved) {
				continue
			}
			return false, err
		}

		if page.Published {
			continue
		}
		if page.Ready {
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_file_ready_for_head_confirmation", "repository_id": c.id, "files": page.Files, "bytes": page.Bytes})
		}
		return true, nil
	}
	return false, nil
}
