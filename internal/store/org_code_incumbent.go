//go:build native_code_overlay

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/openclaw/gitcrawl/internal/orgcode"
)

// The ordinary organization turn observes a default head only. It never writes
// primary code. The incumbent's local Git object scan independently pins bytes.
// An observation is historical evidence for at most one normal refresh interval.
func (s *Store) NativeManifestPlan(ctx context.Context, repo Repository, snap CodeSnapshot, tree string, manifest orgcode.Receipt) (OrgCodeReceipt, error) {
	var zero OrgCodeReceipt
	if repo.FullName != "openclaw/openclaw" || repo.ID != snap.RepoID || snap.WorktreeDirty || snap.SourceRoot == "" || !IsIncumbentOrgCodeRepo(repo.GitHubRepoID) || manifest.FilesIndexed != snap.FileCount || manifest.BytesIndexed != snap.ByteCount {
		return zero, errors.New("primary snapshot binding differs")
	}
	raw, err := s.AnalyticsState(ctx, "org_code_progress_v1:"+repo.GitHubRepoID)
	if err != nil {
		return zero, err
	}
	var p struct {
		Repository struct {
			ID   string `json:"github_repo_id"`
			Node string `json:"node_id"`
			Name string `json:"full_name"`
		}
		Status string
		Head   struct {
			Branch, Commit, Tree string
			Empty                bool
		}
		Observed time.Time
	}
	if err = orgCodeDecode(raw, &p); err != nil {
		return zero, errors.New("no valid incumbent head evidence")
	}
	now := time.Now().UTC()
	if p.Status != "incumbent_head_observed" || p.Observed.After(now) || now.Sub(p.Observed) > 15*time.Minute || p.Repository.ID != repo.GitHubRepoID || p.Repository.Name != repo.FullName || p.Head.Empty || p.Head.Branch != "main" || p.Head.Commit != snap.GitSHA || p.Head.Tree != tree {
		return zero, errors.New("fresh matching default head required")
	}
	grantRaw, err := s.AnalyticsState(ctx, "org_watch_public_v1:openclaw")
	if err != nil {
		return zero, err
	}
	var grant struct {
		OrgID string `json:"org_id"`
	}
	if err = orgCodeDecode(grantRaw, &grant); err != nil {
		return zero, errors.New("no valid incumbent public grant")
	}
	manifest.Head = orgcode.Head{RepoID: p.Repository.ID, NodeID: p.Repository.Node, FullName: repo.FullName, Branch: p.Head.Branch, Commit: snap.GitSHA, Tree: tree}
	r, err := (OrgCodePublication{OrgLogin: "openclaw", OrgID: grant.OrgID, LocalRepoID: repo.ID, SourceTime: p.Observed, Manifest: manifest}).receipt()
	if err != nil {
		return zero, err
	}
	r.GrantGeneration, _, err = s.checkOrgCodeAuthority(ctx, r, now)
	if err != nil {
		return zero, err
	}
	return r, nil
}

// Compare immutable member identity separately from grant/observation clocks:
// an unchanged accepted generation need not settle the ordinary writer again.
func incumbentPrior(old, r OrgCodeReceipt) (bool, error) {
	if old.Schema != r.Schema || old.RepoID != r.RepoID || old.GitHubRepoID != r.GitHubRepoID || old.NodeID != r.NodeID || old.OrgLogin != r.OrgLogin || old.OrgID != r.OrgID || old.FullName != r.FullName || old.SnapshotID <= 0 {
		return false, errors.New("prior incumbent manifest identity differs")
	}
	if old.Commit == r.Commit && old.Tree != r.Tree || old.Tree == r.Tree && (old.Status != r.Status || old.ManifestSHA256 != r.ManifestSHA256 || old.FilesIndexed != r.FilesIndexed || old.BytesIndexed != r.BytesIndexed || old.SkippedBinary != r.SkippedBinary || old.SkippedLarge != r.SkippedLarge || old.SkippedNonRegular != r.SkippedNonRegular) {
		return false, errors.New("prior incumbent manifest equivocates")
	}
	before, e := time.Parse(time.RFC3339Nano, old.SourceTime)
	after, err := time.Parse(time.RFC3339Nano, r.SourceTime)
	if e != nil || err != nil {
		return false, errors.New("invalid incumbent observation clock")
	}
	same := old.Commit == r.Commit && old.Branch == r.Branch
	if !same && !after.After(before) {
		return false, errors.New("stale incumbent manifest")
	}
	return same, nil
}
func (s *Store) NativeManifestCurrent(ctx context.Context, id int64, r OrgCodeReceipt) (bool, error) {
	var old OrgCodeReceipt
	found, err := s.readOrgCodeRecord(ctx, OrgCodeManifestPrefix+r.GitHubRepoID, &old)
	if err != nil || !found {
		return false, err
	}
	same, err := incumbentPrior(old, r)
	return same && old.SnapshotID == id, err
}

// NativeManifestCommit runs under the incumbent's settled runner.lock. Never
// calls ReplaceCodeSnapshot inside WithTx (it opens a new transaction). Only
// one insert/delete pass, using the same schema and FTS triggers as before.
// Renewed grants/changed heads cannot silently authorize an old prepared plan.
func (s *Store) NativeManifestCommit(ctx context.Context, repo Repository, snap CodeSnapshot, docs []CodeDocument, tree string, m orgcode.Receipt, pre OrgCodeReceipt) (id int64, same bool, accepted *OrgCodeReceipt, err error) {
	if !IsIncumbentOrgCodeRepo(repo.GitHubRepoID) || repo.FullName != "openclaw/openclaw" || repo.ID != snap.RepoID || snap.WorktreeDirty {
		err = errors.New("not the reserved clean incumbent repository")
		return
	}
	err = s.withTxOnce(ctx, func(tx *Store) error {
		if _, e := tx.q().ExecContext(ctx, "UPDATE analytics_collection_state SET value=value WHERE 0"); e != nil {
			return e
		}
		var e error
		id, same, e = tx.NativeCodeSnapshotMatches(ctx, snap, docs)
		if e != nil {
			return e
		}
		if !same {
			e = tx.q().QueryRowContext(ctx, `INSERT INTO code_snapshots(repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) VALUES(?,?,?,0,?,?,?) RETURNING id`, snap.RepoID, snap.SourceRoot, snap.GitSHA, snap.FileCount, snap.ByteCount, snap.IndexedAt).Scan(&id)
			if e != nil {
				return e
			}
			stmt, e := tx.q().PrepareContext(ctx, `INSERT INTO code_documents(snapshot_id,repo_id,path,language,content_hash,text_content,byte_size,updated_at) VALUES(?,?,?,?,?,?,?,?)`)
			if e != nil {
				return e
			}
			defer stmt.Close()
			for _, d := range docs {
				if _, e = stmt.ExecContext(ctx, id, snap.RepoID, d.Path, d.Language, d.ContentHash, d.Text, d.ByteSize, d.UpdatedAt); e != nil {
					return e
				}
			}
			if _, e = tx.q().ExecContext(ctx, `DELETE FROM code_snapshots WHERE repo_id=? AND id<>?`, snap.RepoID, id); e != nil {
				return e
			}
		}
		key := OrgCodeManifestPrefix + repo.GitHubRepoID
		// A new legacy snapshot must never leave a common current pointer to its
		// pruned predecessor, even if the head probe/grant isn't available yet.
		drop := func() error {
			if !same {
				_, e := tx.q().ExecContext(ctx, `DELETE FROM analytics_collection_state WHERE name=?`, key)
				return e
			}
			return nil
		}
		if pre.Schema == "" {
			return drop()
		}
		current, e := tx.NativeManifestPlan(ctx, repo, snap, tree, m)
		if e != nil || current != pre {
			return drop()
		}
		currentAlready, e := tx.NativeManifestCurrent(ctx, id, current)
		if e != nil {
			return e
		}
		if currentAlready {
			return nil
		}
		stored, e := tx.LatestCodeSnapshot(ctx, snap.RepoID)
		if e != nil {
			return e
		}
		if stored.ID != id {
			return fmt.Errorf("incumbent current snapshot changed")
		}
		if same {
			// First adoption of legacy rows: metadata alone cannot authenticate text.
			// Stream each existing row once, do not reinsert text or rebuild FTS.
			byPath := make(map[string]string, len(docs))
			for _, d := range docs {
				byPath[d.Path] = d.Text
			}
			rows, e := tx.q().QueryContext(ctx, "SELECT path,text_content FROM code_documents WHERE snapshot_id=?", id)
			if e != nil {
				return e
			}
			defer rows.Close()
			for rows.Next() {
				var path, text string
				if e = rows.Scan(&path, &text); e != nil {
					return e
				}
				expected, ok := byPath[path]
				if !ok || text != expected {
					return fmt.Errorf("incumbent stored text differs")
				}
				delete(byPath, path)
			}
			if e = rows.Err(); e != nil {
				return e
			}
			if len(byPath) != 0 {
				return fmt.Errorf("missing incumbent stored text")
			}
		}
		// Recheck clocks after potentially substantial existing text verification.
		current, e = tx.NativeManifestPlan(ctx, repo, snap, tree, m)
		if e != nil || current != pre {
			return drop()
		}
		if e = tx.supersedeOrgCodeUnborn(ctx, current); e != nil {
			return e
		}
		current.SnapshotID = id
		current.AcceptedAt = time.Now().UTC().Format(time.RFC3339Nano)
		b, e := json.Marshal(current)
		if e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(ctx, key, string(b)); e != nil {
			return e
		}
		// If the grant expires during the receipt write, roll back the whole
		// attempt rather than expose even a transient unauthorized receipt.
		final, err := tx.NativeManifestPlan(ctx, repo, snap, tree, m)
		if err != nil {
			return err
		}
		if final != pre {
			return errors.New("incumbent authority changed at commit")
		}
		accepted = &current
		return nil
	})
	return
}
