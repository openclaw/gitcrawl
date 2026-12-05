package cli

import (
	"context"
	"encoding/json"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"strconv"
	"time"
)

func (a *App) publishReadyPeerStage(ctx context.Context, s *store.Store, w *orgWatch, r gh.OrgRepository, observe func(time.Time) (gh.OrgCodeHead, error), save func(gh.OrgCodeHead, time.Time, string) error) (bool, string, error) {
	id := strconv.FormatInt(r.ID, 10)
	stage, sourceAt, snapshot, ready, e := s.CompletedOrgFileStage(ctx, id)
	if e != nil || !ready {
		return false, "file_stage", e
	}
	if stage.RepoID != id || stage.NodeID != r.NodeID || stage.FullName != r.FullName {
		return true, "file_stage", errors.New("completed stage no longer matches repository")
	}
	original := gh.OrgCodeHead{Branch: stage.Branch, Commit: stage.Commit, Tree: stage.Tree}

	root := filepath.Join(filepath.Dir(w.codeRoot), "org-code-prepared-v1")
	scope := "public-org/" + strconv.FormatInt(w.orgID, 10) + "/" + w.archiveIdentity
	eng, e := orgcode.OpenCompletePrepared(ctx, root, scope, stage)
	if e != nil {
		return true, "prepared_unavailable", e
	}
	if eng == nil {
		return false, "prepared_unavailable", nil
	}
	defer eng.Close()
	manifest, e := eng.Status(ctx)
	if e != nil || !manifest.Complete {
		return false, "prepared_unavailable", e
	}
	currentAt := time.Now().UTC()
	current, e := observe(currentAt)
	if e != nil {
		return true, "head_unavailable", e
	}
	if current.Empty || current.Branch != original.Branch {
		return false, "branch_changed", nil
	}
	var rid int64
	e = s.DB().QueryRowContext(ctx, "select id from repositories where full_name=? and github_repo_id=?", r.FullName, id).Scan(&rid)
	if e != nil {
		return true, "owner_unavailable", e
	}
	publication := store.OrgCodePublication{OrgLogin: w.org, OrgID: strconv.FormatInt(w.orgID, 10), LocalRepoID: rid, SourceTime: currentAt, Manifest: manifest}
	if current == original {
		got, e := s.PromoteOrgCodePage(ctx, publication)
		if e != nil {
			return true, "not_published", e
		}
		a.recordOrdinaryFilePublication(got, current.Commit)
		return true, "accepted", save(current, currentAt, "accepted")
	}
	if sourceAt.IsZero() || sourceAt.After(currentAt) {
		return false, "no_historical_observation", nil
	}
	raw, e := s.AnalyticsState(ctx, store.OrgCodeManifestPrefix+id)
	if e != nil {
		return true, "checkpoint", e
	}
	priorCommit := ""
	var priorSnapshot int64
	if raw != "" {
		var prior store.OrgCodeReceipt
		if json.Unmarshal([]byte(raw), &prior) != nil || prior.GitHubRepoID != id || prior.NodeID != r.NodeID || prior.FullName != r.FullName || prior.RepoID != rid {
			return true, "checkpoint", errors.New("previous native file receipt differs")
		}
		if prior.Branch != stage.Branch || prior.Commit == stage.Commit {
			return false, "retained", nil
		}
		at, e := time.Parse(time.RFC3339Nano, prior.SourceTime)
		if e != nil || !sourceAt.After(at) {
			return false, "older_stage", nil
		}
		ok, e := w.expansion.OrgCodeAncestor(ctx, r, gh.OrgCodeHead{Branch: prior.Branch, Commit: prior.Commit, Tree: prior.Tree}, original)
		if e != nil || !ok {
			return e != nil, "branch_changed", e
		}
		priorCommit = prior.Commit
		priorSnapshot = prior.SnapshotID
	}
	ok, e := w.expansion.OrgCodeAncestor(ctx, r, original, current)
	if e != nil || !ok {
		return e != nil, "branch_changed", e
	}
	currentAt = time.Now().UTC()
	latest, e := observe(currentAt)
	if e != nil {
		return true, "head_unavailable", e
	}
	if latest != current {
		return true, "head_moved", nil
	}
	if e = save(current, currentAt, "staging"); e != nil {
		return true, "checkpoint", e
	}
	publication.SourceTime = sourceAt
	publication.Ancestry = &store.OrgCodeAncestry{Snapshot: snapshot, PriorSnapshot: priorSnapshot, Repository: id, NativeRepo: rid, Branch: stage.Branch, Previous: priorCommit, Base: stage.Commit, BaseTree: stage.Tree, Head: current.Commit, HeadTree: current.Tree, Observed: currentAt}
	got, e := s.PromoteOrgCodePage(ctx, publication)
	if e != nil {
		return true, "not_published", e
	}
	a.recordOrdinaryFilePublication(got, current.Commit)
	return true, "accepted_prior_head", nil
}

func (a *App) recordOrdinaryFilePublication(v store.OrgCodeReceipt, head string) {
	if a.Stderr != nil {
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_file_publication", "repository_id": v.GitHubRepoID, "repository": v.FullName, "commit": v.Commit, "tree": v.Tree, "current_head": head, "snapshot": v.SnapshotID, "manifest_sha256": v.ManifestSHA256, "source_time": v.SourceTime, "accepted_at": v.AcceptedAt})
	}
}
