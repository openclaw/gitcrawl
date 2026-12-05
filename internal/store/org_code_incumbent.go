//go:build native_code_overlay

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/openclaw/gitcrawl/internal/orgcode"
)

// The ordinary organization turn observes a default head only. It never writes
// primary code. The incumbent's local Git object scan independently pins bytes.
// An observation is historical evidence for at most one normal refresh interval.
type NativeIncumbentHead struct {
	Archive                                             os.FileInfo
	GrantGeneration                                     string
	OrgID, ProviderID, Node, Name, Branch, Commit, Tree string
	Observed                                            time.Time
}

var ErrNativeManifestDeferred = errors.New("incumbent publication deferred; prior accepted source retained")

func (s *Store) NativeIncumbentAuthority(ctx context.Context, repo Repository) (string, string, string, error) {
	if !IsIncumbentOrgCodeRepo(repo.GitHubRepoID) || repo.FullName != "openclaw/openclaw" {
		return "", "", "", errors.New("incorrect incumbent owner")
	}
	raw, e := s.AnalyticsState(ctx, "org_watch_public_v1:openclaw")
	var grant struct {
		OrgID string `json:"org_id"`
	}
	var meta struct {
		Node string `json:"node_id"`
	}
	if e != nil || orgCodeDecode(raw, &grant) != nil || json.Unmarshal([]byte(repo.RawJSON), &meta) != nil || meta.Node == "" {
		return "", "", "", errors.New("incumbent source authority unavailable")
	}
	now := time.Now().UTC()
	r := OrgCodeReceipt{OrgLogin: "openclaw", OrgID: grant.OrgID, GitHubRepoID: repo.GitHubRepoID, NodeID: meta.Node, FullName: repo.FullName, RepoID: repo.ID, SourceTime: now.Format(time.RFC3339Nano)}
	gen, _, e := s.checkOrgCodeAuthority(ctx, r, now)
	if e != nil {
		return "", "", "", e
	}
	for _, k := range []string{"org_watch_expansion_not_before_v1:openclaw", "org_watch_actors_not_before_v1:openclaw"} {
		value, e := s.AnalyticsState(ctx, k)
		if e != nil {
			return "", "", "", e
		}
		if value != "" {
			until, e := time.Parse(time.RFC3339Nano, value)
			if e != nil || now.Before(until) {
				return "", "", "", errors.New("native GitHub retry deadline is active")
			}
		}
	}
	return grant.OrgID, meta.Node, gen, nil
}
func (s *Store) NativeManifestPlan(ctx context.Context, repo Repository, snap CodeSnapshot, tree string, manifest orgcode.Receipt) (OrgCodeReceipt, error) {
	return s.NativeManifestPlanVerified(ctx, repo, snap, tree, manifest, nil)
}
func (s *Store) NativeManifestPlanVerified(ctx context.Context, repo Repository, snap CodeSnapshot, tree string, manifest orgcode.Receipt, proof *NativeIncumbentHead) (OrgCodeReceipt, error) {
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
	if proof != nil {
		oid, node, gen, e := s.NativeIncumbentAuthority(ctx, repo)
		st, statErr := os.Stat(s.Path())
		if statErr != nil || proof.Archive == nil || !os.SameFile(st, proof.Archive) || gen != proof.GrantGeneration {
			return zero, errors.New("incumbent proof archive or grant generation changed")
		}
		if !p.Observed.Before(proof.Observed) && (p.Head.Empty || p.Head.Branch != proof.Branch || p.Head.Commit != proof.Commit || p.Head.Tree != proof.Tree) {
			return zero, errors.New("newer incumbent default-head observation conflicts")
		}
		if e != nil || oid != proof.OrgID || node != proof.Node || proof.ProviderID != repo.GitHubRepoID || proof.Name != repo.FullName {
			return zero, errors.New("independent incumbent proof owner differs")
		}
		p.Repository.ID, p.Repository.Node, p.Repository.Name = proof.ProviderID, proof.Node, proof.Name
		p.Status = "incumbent_head_observed"
		p.Observed = proof.Observed
		p.Head.Branch, p.Head.Commit, p.Head.Tree = proof.Branch, proof.Commit, proof.Tree
		p.Head.Empty = false
	}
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
	return s.NativeManifestCommitVerified(ctx, repo, snap, docs, tree, m, pre, nil)
}
func (s *Store) NativeManifestCommitVerified(ctx context.Context, repo Repository, snap CodeSnapshot, docs []CodeDocument, tree string, m orgcode.Receipt, pre OrgCodeReceipt, proof *NativeIncumbentHead) (id int64, same bool, accepted *OrgCodeReceipt, err error) {
	if !IsIncumbentOrgCodeRepo(repo.GitHubRepoID) || repo.FullName != "openclaw/openclaw" || repo.ID != snap.RepoID || snap.WorktreeDirty {
		err = errors.New("not the reserved clean incumbent repository")
		return
	}
	err = s.withTxOnce(ctx, func(tx *Store) error {
		if _, e := tx.q().ExecContext(ctx, "UPDATE analytics_collection_state SET value=value WHERE 0"); e != nil {
			return e
		}

		if pre.Schema == "" {
			return ErrNativeManifestDeferred
		}
		current, e := tx.NativeManifestPlanVerified(ctx, repo, snap, tree, m, proof)
		if e != nil || current != pre {
			return ErrNativeManifestDeferred
		}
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
		current, e = tx.NativeManifestPlanVerified(ctx, repo, snap, tree, m, proof)
		if e != nil || current != pre {
			return ErrNativeManifestDeferred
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
		if proof != nil {
			progress := "org_code_progress_v1:" + repo.GitHubRepoID
			var prior string
			if e = tx.q().QueryRowContext(ctx, "select json_extract(value,'$.observed') from analytics_collection_state where name=?", progress).Scan(&prior); e != nil {
				return e
			}
			at, e := time.Parse(time.RFC3339Nano, prior)
			if e != nil {
				return e
			}
			if proof.Observed.After(at) {
				_, e = tx.q().ExecContext(ctx, `update analytics_collection_state set value=json_set(value,'$.status','incumbent_head_observed','$.head',json_object('Branch',?,'Commit',?,'Tree',?,'Empty',json('false')),'$.observed',?,'$.next_check',?),updated_at=? where name=?`, proof.Branch, proof.Commit, proof.Tree, proof.Observed.UTC().Format(time.RFC3339Nano), proof.Observed.Add(2*time.Minute).UTC().Format(time.RFC3339Nano), current.AcceptedAt, progress)
				if e != nil {
					return e
				}
			}
		}
		if e = tx.SetAnalyticsState(ctx, key, string(b)); e != nil {
			return e
		}
		// If the grant expires during the receipt write, roll back the whole
		// attempt rather than expose even a transient unauthorized receipt.
		final, err := tx.NativeManifestPlanVerified(ctx, repo, snap, tree, m, proof)
		if err != nil || final != pre {
			return ErrNativeManifestDeferred
		}
		accepted = &current
		return nil
	})
	return
}
