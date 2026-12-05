package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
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
	TreeReads      int   `json:"tree_read_attempts"`
	BlobReads      int   `json:"blob_read_attempts"`
	BlobBytes      int64 `json:"verified_blob_bytes"`
	CacheTrees     int   `json:"cached_tree_reads,omitempty"`
	CacheBlobs     int   `json:"cached_blob_reads,omitempty"`
	CacheBytes     int64 `json:"cached_blob_bytes,omitempty"`
	CacheFallbacks int   `json:"cache_fallbacks,omitempty"`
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
	openStage := func(h gh.OrgCodeHead) (*orgcode.Engine, error) {
		if w.archiveIdentity == "" {
			return nil, errors.New("missing enrolled archive identity")
		}
		scope := "public-org/" + strconv.FormatInt(w.orgID, 10) + "/" + w.archiveIdentity
		return orgcode.OpenForGrant(w.codeRoot, scope, orgcode.Head{RepoID: id, NodeID: r.NodeID, FullName: r.FullName, Branch: h.Branch, Commit: h.Commit, Tree: h.Tree}, orgcode.Limits{})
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
			eng, e := openStage(p.Head)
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
	var head gh.OrgCodeHead
	if p.Status == "staging" || p.Status == "ready" {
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
				if e != nil {
					return "checkpoint", e
				}
				if snap.ID == accepted.SnapshotID && snap.GitSHA == head.Commit && !snap.WorktreeDirty {
					return save("unchanged", time.Now().Add(orgCodeRefresh))
				}
			}
		}
		if _, e := save("staging", time.Time{}); e != nil {
			return "checkpoint", e
		}
	}
	if e := os.MkdirAll(w.codeRoot, 0700); e != nil {
		return "storage", e
	}
	free, e := portableFreeBytes(w.codeRoot)
	if e != nil {
		return "storage", e
	}
	if free < 4<<30 {
		return save("disk_pressure", time.Now().Add(orgCodeRefresh))
	}
	eng, e := openStage(head)
	if e != nil {
		return "storage", e
	}
	defer eng.Close()
	remote := orgCodeObjects{w.expansion, r, &transfer}
	ordinary := orgcode.Budget{MaxRequests: 4, MaxWork: 512, MaxBlobBytes: 2 << 20, MaxDuration: 5 * time.Second}
	cached, cacheErr := openOrgGitCache(ctx, w.codeRoot, r, head, &transfer)
	var receipt orgcode.Receipt
	if cached != nil {
		// Larger allowances apply only to local reads; never pass them to the
		// HTTP source. The enclosing repository and primary deadlines still apply.
		receipt, cacheErr = eng.Step(ctx, cached, orgcode.Budget{MaxRequests: 8192, MaxWork: 8192, MaxBlobBytes: 48 << 20, MaxDuration: 5 * time.Second})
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
