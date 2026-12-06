package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
)

const orgCodeRefresh = 15 * time.Minute

type orgCodeProgress struct {
	Repository   orgBinding     `json:"repository"`
	Head         gh.OrgCodeHead `json:"head"`
	Status       string         `json:"status"`
	Observed     time.Time      `json:"observed"`
	NextCheck    time.Time      `json:"next_check,omitempty"`
	PrunePending bool           `json:"prune_pending,omitempty"`
}
type orgCodeObjects struct {
	c     *gh.Client
	r     gh.OrgRepository
	stats *orgCodeTransfer
}

type orgCodeTransfer struct {
	Commit         string `json:"commit,omitempty"`
	Tree           string `json:"tree,omitempty"`
	TreeReads      int    `json:"tree_read_attempts"`
	BlobReads      int    `json:"blob_read_attempts"`
	BlobBytes      int64  `json:"verified_blob_bytes"`
	CacheTrees     int    `json:"cached_tree_reads,omitempty"`
	CacheBlobs     int    `json:"cached_blob_reads,omitempty"`
	CacheBytes     int64  `json:"cached_blob_bytes,omitempty"`
	CacheFallbacks int    `json:"cache_fallbacks,omitempty"`
}

func (p orgCodeObjects) FetchTree(ctx context.Context, sha string) ([]orgcode.Entry, error) {
	p.stats.TreeReads++
	list, e := p.c.OrgCodeTree(ctx, p.r, sha)
	if e != nil {
		return nil, e
	}
	v := make([]orgcode.Entry, len(list))
	for i, k := range list {
		v[i] = orgcode.Entry{Name: k.Name, Mode: k.Mode, Type: k.Type, SHA: k.SHA, Size: k.Size}
	}
	return v, nil
}
func (p orgCodeObjects) FetchBlob(ctx context.Context, sha string, n int64) ([]byte, error) {
	p.stats.BlobReads++
	data, err := p.c.OrgCodeBlob(ctx, p.r, sha, n)
	if err == nil {
		p.stats.BlobBytes += int64(len(data))
	}
	return data, err
}

func (w *orgWatch) codeGrant(ctx context.Context, s *store.Store, r gh.OrgRepository) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.RLock()
	v := w.current
	valid := !w.publicationFailed && v.Complete && v.OrgID == strconv.FormatInt(w.orgID, 10) && v.OrgLogin == w.org && v.Schema == "gitcrawl.org-public-grants.v1"
	t, e := time.Parse(time.RFC3339Nano, v.Observed)
	x, z := time.Parse(time.RFC3339Nano, v.Expires)
	now := time.Now()
	valid = valid && e == nil && z == nil && !now.Before(t) && now.Before(x) && x.Sub(t) <= orgFreshness
	matches := 0
	for _, g := range v.Repositories {
		if g.orgBinding.overlaps(binding(r)) {
			if g.orgBinding != binding(r) || g.Visibility != "public" || (g.Membership != "public_org" && g.Membership != "installation") {
				valid = false
			}
			matches++
		}
	}
	w.mu.RUnlock()
	if !valid || matches != 1 {
		return gh.ErrOrgCodeGrant
	}
	w.retryMu.Lock()
	blocked := now.Before(w.pendingRetry)
	w.retryMu.Unlock()
	if blocked {
		return errOrgCooldown
	}
	return w.expansionReady(ctx, s)
}
func (a *App) orgCodeStep(ctx context.Context, s *store.Store, w *orgWatch, r gh.OrgRepository) (outcome string, retErr error) {
	var transfer orgCodeTransfer
	// These count logical object reads and verified payload bytes only, not
	// auth/confirmation traffic or billed quota. A failed turn is not a file.
	defer func() {
		if retErr != nil && gh.IsOrgIdentityError(retErr) {
			retErr = scopeAssertion("file_"+outcome, "unresolved", nil, retErr)
		}
		if a.Stderr != nil {
			_ = json.NewEncoder(a.Stderr).Encode(struct {
				Event    string          `json:"event"`
				ID       string          `json:"repository_id"`
				Outcome  string          `json:"outcome"`
				Transfer orgCodeTransfer `json:"objects"`
			}{"org_code_object_turn", strconv.FormatInt(r.ID, 10), outcome, transfer})
		}
	}()
	grant := func(c context.Context, which gh.OrgRepository) error {
		if which != r {
			return gh.ErrOrgCodeGrant
		}
		return w.codeGrant(c, s, r)
	}
	ctx = gh.WithOrgCodeGrant(ctx, grant)
	if err := grant(ctx, r); err != nil {
		return "not_authorized", err
	}
	id := strconv.FormatInt(r.ID, 10)
	key := "org_code_progress_v1:" + id
	p := orgCodeProgress{Repository: binding(r)}
	raw, err := s.AnalyticsState(ctx, key)
	if err != nil {
		return "checkpoint", err
	}
	if raw != "" {
		if json.Unmarshal([]byte(raw), &p) != nil || p.Repository != binding(r) {
			return "checkpoint", errors.New("organization code checkpoint mismatch")
		}
	}
	save := func(status string, next time.Time) (string, error) {
		if e := grant(ctx, r); e != nil {
			return "not_authorized", e
		}
		p.Status, p.NextCheck = status, next
		v, e := json.Marshal(p)
		if e != nil {
			return "checkpoint", e
		}
		return status, s.SetAnalyticsState(ctx, key, string(v))
	}
	mode, err := s.AnalyticsState(ctx, store.OrgCodePagingMode)
	if err != nil {
		return "storage", err
	}
	paging := nativeFilePageWrites && mode == "enabled"
	openStage := func(h gh.OrgCodeHead, prepared bool) (*orgcode.Engine, error) {
		if w.archiveIdentity == "" {
			return nil, errors.New("missing enrolled archive identity")
		}
		scope := "public-org/" + strconv.FormatInt(w.orgID, 10) + "/" + w.archiveIdentity
		root, limits := w.codeRoot, orgcode.Limits{}
		if prepared {
			root = filepath.Join(filepath.Dir(w.codeRoot), "org-code-prepared-v1")
			limits = orgcode.PreparedLimits()
		}
		return orgcode.OpenForGrantContext(ctx, root, scope, orgcode.Head{RepoID: id, NodeID: r.NodeID, FullName: r.FullName, Branch: h.Branch, Commit: h.Commit, Tree: h.Tree}, limits)
	}
	if paging {
		pruneKey := "org_file_ancestry_prune_v1:" + id
		pending, e := s.AnalyticsState(ctx, pruneKey)
		if e != nil {
			return "cleanup", e
		}
		if pending != "" {
			var old store.OrgCodeReceipt
			if json.Unmarshal([]byte(pending), &old) != nil || old.GitHubRepoID != id || old.NodeID != r.NodeID || old.FullName != r.FullName || old.SnapshotID <= 0 {
				return "cleanup", errors.New("invalid accepted prepared generation for upkeep")
			}
			live, e := s.AnalyticsState(ctx, store.OrgCodeManifestPrefix+id)
			if e != nil {
				return "cleanup", e
			}
			var active store.OrgCodeReceipt
			if json.Unmarshal([]byte(live), &active) != nil {
				return "cleanup", errors.New("accepted native pointer unavailable")
			}
			done := active != old
			if !done {
				eng, e := orgcode.OpenCompletePrepared(ctx, filepath.Join(filepath.Dir(w.codeRoot), "org-code-prepared-v1"), "public-org/"+strconv.FormatInt(w.orgID, 10)+"/"+w.archiveIdentity, orgcode.Head{RepoID: id, FullName: r.FullName, NodeID: r.NodeID, Branch: old.Branch, Commit: old.Commit, Tree: old.Tree})
				if e != nil {
					return "cleanup", e
				}
				if eng == nil {
					done = true
				} else {
					verified, err := eng.Status(ctx)
					eng.Close()
					if err != nil || !verified.Complete || verified.Digest != old.ManifestSHA256 || verified.FilesIndexed != old.FilesIndexed || verified.BytesIndexed != old.BytesIndexed {
						return "cleanup", errors.New("prepared upkeep differs from accepted native manifest")
					}
					writer, err := openStage(gh.OrgCodeHead{Branch: old.Branch, Commit: old.Commit, Tree: old.Tree}, true)
					if err != nil {
						return "cleanup", err
					}
					current, err := writer.Status(ctx)
					if err == nil && current == verified {
						done, err = writer.PruneAccepted(ctx, 256)
					} else if err == nil {
						err = errors.New("accepted preparation changed before upkeep")
					}
					writer.Close()
					if err != nil {
						return "cleanup", err
					}
				}
			}
			if done {
				if e = s.SetAnalyticsState(ctx, pruneKey, ""); e != nil {
					return "cleanup", e
				}
			}
		}
	}
	if nativeFilePageWrites && mode == "enabled" {
		var retiredRepo int64
		if err = s.DB().QueryRowContext(ctx, "select coalesce((select cs.repo_id from code_snapshots cs join repositories r on r.id=cs.repo_id where r.github_repo_id=? and r.full_name=? and cs.source_root=? limit 1),0)", id, r.FullName, store.OrgCodeRetiredRoot).Scan(&retiredRepo); err != nil {
			return "storage", err
		}
		if retiredRepo != 0 {
			free, e := portableFreeBytes(filepath.Dir(s.Path()))
			if e != nil || free < 8<<30 {
				return "disk_pressure", e
			}
			if _, e = s.PruneRetiredCodePage(ctx, retiredRepo); e != nil {
				return "cleanup", e
			}
		}
	}
	if !p.NextCheck.IsZero() && time.Now().Before(p.NextCheck) {
		if p.PrunePending && (p.Status == "accepted" || p.Status == "unchanged") {
			raw, e := s.AnalyticsState(ctx, store.OrgCodeManifestPrefix+id)
			if e != nil {
				return "checkpoint", e
			}
			var accepted store.OrgCodeReceipt
			if json.Unmarshal([]byte(raw), &accepted) != nil || accepted.GitHubRepoID != id || accepted.NodeID != r.NodeID || accepted.FullName != r.FullName || accepted.Branch != p.Head.Branch || accepted.Commit != p.Head.Commit || accepted.Tree != p.Head.Tree {
				return "checkpoint", errors.New("cache upkeep requires matching accepted head")
			}
			eng, e := openStage(p.Head, accepted.Publication == "paged-v1")
			if e != nil {
				return "storage", e
			}
			defer eng.Close()
			done, e := eng.PruneAccepted(ctx, 256)
			if e != nil {
				return "cache_upkeep", e
			}
			if done {
				p.PrunePending = false
				_, e = save(p.Status, p.NextCheck)
				return "not_due", e
			}
			return "cache_upkeep", nil
		}
		return "not_due", nil
	}
	// OrgCodeHead authenticates provider repo + owning organization in the
	// same response. Ordinary discussion rows may have only minimal repo
	// metadata; never manufacture owner identity from a name or cached grant.
	var localID int64
	observe := func(at time.Time) (gh.OrgCodeHead, error) {
		h, e := w.expansion.OrgCodeHead(ctx, r)
		if e != nil {
			return gh.OrgCodeHead{}, e
		}
		if e = grant(ctx, r); e != nil {
			return gh.OrgCodeHead{}, e
		}
		localID, e = s.BindOrgCodeHeadOwner(ctx, w.org, strconv.FormatInt(w.orgID, 10), id, r.NodeID, r.FullName, at)
		return h, e
	}
	// The enrolled primary has an existing immutable-Git code producer. Its
	// manifest must be adopted by that owner, never overwritten by this lane.
	// Record only default-head evidence for the bridge; no file fetch or
	// code snapshot publication (and no completion claim) happens here.
	if store.IsIncumbentOrgCodeRepo(id) {
		p.Observed = time.Now().UTC()
		observed, e := observe(p.Observed)
		if e != nil {
			return "head_unavailable", e
		}
		p.Head = observed
		return save("incumbent_head_observed", p.Observed.Add(2*time.Minute))
	}
	unborn := func(observed time.Time) (string, error) {
		if e := grant(ctx, r); e != nil {
			return "not_authorized", e
		}
		if e := s.PublishOrgCodeUnborn(ctx, w.org, strconv.FormatInt(w.orgID, 10), localID, id, r.NodeID, r.FullName, observed); e != nil {
			return "not_published", e
		}
		return save("empty_repository", observed.Add(orgCodeRefresh))
	}
	if paging {
		handled, outcome, e := a.publishReadyPeerStage(ctx, s, w, r, observe, func(next gh.OrgCodeHead, at time.Time, state string) error {
			p.Head, p.Observed = next, at
			p.PrunePending = state == "accepted"
			nextCheck := time.Time{}
			if state == "accepted" {
				nextCheck = at.Add(orgCodeRefresh)
			}
			_, err := save(state, nextCheck)
			return err
		})
		if e != nil || handled {
			return outcome, e
		}
	}
	var head gh.OrgCodeHead
	if (p.Status == "staging" || p.Status == "ready") && (!paging || (!p.Observed.IsZero() && time.Since(p.Observed) <= orgCodeRefresh)) {
		head = p.Head
	} else {
		p.Observed = time.Now().UTC()
		head, err = observe(p.Observed)
		if err != nil {
			return "head_unavailable", err
		}
		p.Head = head
		if head.Empty {
			return unborn(p.Observed)
		}
		existing, e := s.AnalyticsState(ctx, store.OrgCodeManifestPrefix+id)
		if e != nil {
			return "checkpoint", e
		}
		if existing != "" {
			var accepted store.OrgCodeReceipt
			if json.Unmarshal([]byte(existing), &accepted) != nil {
				return "checkpoint", errors.New("invalid code receipt")
			}
			if accepted.GitHubRepoID == id && accepted.NodeID == r.NodeID && accepted.FullName == r.FullName && accepted.RepoID == localID && accepted.Branch == head.Branch && accepted.Commit == head.Commit && accepted.Tree == head.Tree {
				snap, e := s.LatestCodeSnapshot(ctx, localID)
				if e != nil && !errors.Is(e, store.ErrOrgCodeFileSealStale) {
					return "checkpoint", e
				}
				if e == nil && snap.ID == accepted.SnapshotID && snap.GitSHA == head.Commit && !snap.WorktreeDirty {
					return save("unchanged", time.Now().Add(orgCodeRefresh))
				}
			}
		}
		if _, e := save("staging", time.Time{}); e != nil {
			return "checkpoint", e
		}
	}
	h := orgcode.Head{RepoID: id, NodeID: r.NodeID, FullName: r.FullName, Branch: head.Branch, Commit: head.Commit, Tree: head.Tree}
	preparedRoot := filepath.Join(filepath.Dir(w.codeRoot), "org-code-prepared-v1")
	var prepared *orgcode.Engine
	var prepErr error
	if nativeFilePageWrites && mode == "enabled" {
		prepared, prepErr = orgcode.OpenCompletePrepared(ctx, preparedRoot, "public-org/"+strconv.FormatInt(w.orgID, 10)+"/"+w.archiveIdentity, h)
	}
	if ctx.Err() != nil {
		if prepared != nil {
			prepared.Close()
		}
		return "not_authorized", ctx.Err()
	}
	if prepErr != nil {
		return "prepared_unavailable", prepErr
	}
	if prepared != nil {
		defer prepared.Close()
		seal, err := prepared.Status(ctx)
		if err != nil || !seal.Complete {
			return "prepared_unavailable", errors.New("prepared generation changed")
		}
		saveHead := func() (bool, error) {
			at := time.Now().UTC()
			latest, err := observe(at)
			if err != nil {
				return false, err
			}
			p.Head, p.Observed = latest, at
			if latest != head {
				if latest.Empty {
					_, err = unborn(at)
				} else {
					_, err = save("staging", time.Time{})
				}
				return false, err
			}
			_, err = save("ready", time.Time{})
			return true, err
		}
		if p.Status != "ready" || p.Observed.IsZero() || time.Since(p.Observed) > orgCodeRefresh {
			same, err := saveHead()
			if err != nil {
				return "head_unavailable", err
			}
			if !same {
				return "staging", nil
			}
		}
		if localID == 0 {
			if err = s.DB().QueryRowContext(ctx, "select id from repositories where github_repo_id=? and full_name=?", id, r.FullName).Scan(&localID); err != nil {
				return "owner_unavailable", err
			}
		}
		publication := store.OrgCodePublication{OrgLogin: w.org, OrgID: strconv.FormatInt(w.orgID, 10), LocalRepoID: localID, SourceTime: p.Observed, Manifest: seal}
		// Each SQLite transaction publishes at most one bounded hidden page.
		// Leave time to return to the ordinary primary scheduler.
		for {
			if end, ok := ctx.Deadline(); ok && time.Until(end) < 900*time.Millisecond {
				return "paging", nil
			}
			free, spaceErr := portableFreeBytes(filepath.Dir(s.Path()))
			if spaceErr != nil || free < 8<<30 {
				return "disk_pressure", spaceErr
			}
			page, err := s.StageOrgCodePage(ctx, publication, prepared.IterateAfter)
			if errors.Is(err, store.ErrOrgCodePageMoved) {
				return "paging", nil
			}
			if err != nil {
				return "paging", err
			}
			if !page.Ready {
				continue
			}
			if !page.Published {
				if end, ok := ctx.Deadline(); ok && time.Until(end) < orgMinTurnWindow {
					return "paging", nil
				}
				same, err := saveHead()
				if err != nil {
					return "head_unavailable", err
				}
				if !same {
					return "staging", nil
				}
				publication.SourceTime = p.Observed
				got, err := s.PromoteOrgCodePage(ctx, publication)
				if err != nil {
					return "not_published", err
				}
				a.recordOrdinaryFilePublication(got, p.Head.Commit)
			}
			p.PrunePending = true
			return save("accepted", p.Observed.Add(orgCodeRefresh))
		}
	}
	if e := os.MkdirAll(w.codeRoot, 0700); e != nil {
		return "storage", e
	}
	free, e := portableFreeBytes(w.codeRoot)
	if e != nil {
		return "storage", e
	}
	if free < 4<<30 || (paging && free < 8<<30) {
		return save("disk_pressure", time.Now().Add(orgCodeRefresh))
	}
	eng, e := openStage(head, paging)
	if e != nil {
		return "storage", e
	}
	defer eng.Close()
	transfer.Commit, transfer.Tree = head.Commit, head.Tree
	remote := orgCodeObjects{w.expansion, r, &transfer}
	ordinary := orgcode.Budget{MaxRequests: 4, MaxWork: 8192, MaxBlobBytes: 2 << 20, MaxDuration: 5 * time.Second}
	cached, cacheErr := openOrgGitCache(ctx, w.codeRoot, r, head, &transfer)
	var receipt orgcode.Receipt
	if cached != nil {
		// Larger allowances apply only to local reads; never pass them to the
		// HTTP source. The enclosing repository and primary deadlines still apply.
		receipt, cacheErr = eng.StepLocalObjects(ctx, cached, orgcode.Budget{MaxRequests: 8192, MaxWork: 8192, MaxBlobBytes: 48 << 20, MaxDuration: 5 * time.Second})
		cached.close()
	}
	e = cacheErr
	if cached == nil || (cacheErr != nil && !errors.Is(cacheErr, orgcode.ErrLimit) && !errors.Is(cacheErr, orgcode.ErrPressure)) {
		if err := grant(ctx, r); err != nil {
			return "not_authorized", err
		}
		if cacheErr != nil {
			transfer.CacheFallbacks++
		}
		receipt, e = eng.Step(ctx, remote, ordinary)
	}
	if errors.Is(e, orgcode.ErrLimit) {
		return save("policy_limit", time.Now().Add(orgCodeRefresh))
	}
	if errors.Is(e, orgcode.ErrPressure) {
		return save("cache_pressure", time.Now().Add(orgCodeRefresh))
	}
	if e != nil {
		return "incomplete", e
	}
	if !receipt.Complete {
		// A child clock cannot attest that its current grant survived the
		// fetch. Recheck locally under the still-bound repository turn.
		if e := grant(ctx, r); e != nil {
			return "not_authorized", e
		}
		return "staging", nil
	}
	if _, e = save("ready", time.Time{}); e != nil {
		return "checkpoint", e
	}
	// On this profile all newly observed heads use the same independently
	// verified, resumable preparation, including ordinary GitHub API collection
	// when an operator has never installed or warmed a local Git object cache.
	if paging {
		return "ready", nil
	}
	// A historical accepted head may have moved while staged. Reuse its verified
	// objects on the successor, but never publish it as a current observation.
	observed := time.Now().UTC()
	latest, e := observe(observed)
	if e != nil {
		return "head_unavailable", e
	}
	if latest != head {
		p.Head = latest
		p.Observed = observed
		if latest.Empty {
			return unborn(observed)
		}
		return save("staging", time.Time{})
	}
	if e = grant(ctx, r); e != nil {
		return "not_authorized", e
	}
	_, e = s.PublishOrgCodeManifest(ctx, store.OrgCodePublication{OrgLogin: w.org, OrgID: strconv.FormatInt(w.orgID, 10), LocalRepoID: localID, SourceTime: observed, Manifest: receipt}, eng.Iterate)
	if e != nil {
		return "not_published", e
	}
	p.Observed = observed
	p.PrunePending = true
	return save("accepted", observed.Add(orgCodeRefresh))
}
