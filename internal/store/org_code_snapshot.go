package store

import (
	"context"
	"errors"
	"io"

	"github.com/openclaw/gitcrawl/internal/orgcode"
)

func (st *orgCodeStage) each(ctx context.Context, fn func(orgcode.Member) error) error {
	if _, err := st.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	for _, m := range st.rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		data := make([]byte, m.ByteSize)
		if _, err := io.ReadFull(st.f, data); err != nil {
			return err
		}
		m.Text = string(data)
		if err := fn(m); err != nil {
			return err
		}
	}
	return nil
}
func (r OrgCodeReceipt) sourceRoot() string { return "github:" + r.GitHubRepoID + "/" + r.Tree }
func (s *Store) verifyOrgCodeSnapshot(ctx context.Context, r OrgCodeReceipt, st *orgCodeStage) error {
	var ok bool
	err := s.q().QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM code_snapshots WHERE repo_id=? AND source_root NOT IN ('gitcrawl:staged-v1','gitcrawl:retired-v1'))=1 AND EXISTS(SELECT 1 FROM code_snapshots WHERE id=? AND repo_id=? AND source_root=? AND git_sha=? AND worktree_dirty=0 AND file_count=? AND byte_count=? AND indexed_at=?) AND (SELECT COUNT(*) FROM code_documents WHERE snapshot_id=?)=?`, r.RepoID, r.SnapshotID, r.RepoID, r.sourceRoot(), r.Commit, r.FilesIndexed, r.BytesIndexed, r.AcceptedAt, r.SnapshotID, r.FilesIndexed).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("accepted organization code snapshot is missing or inconsistent")
	}
	stmt, err := s.q().PrepareContext(ctx, `SELECT EXISTS(SELECT 1 FROM code_documents WHERE snapshot_id=? AND repo_id=? AND path=? AND language=? AND content_hash=? AND byte_size=? AND text_content=?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	return st.each(ctx, func(m orgcode.Member) error {
		if err := stmt.QueryRowContext(ctx, r.SnapshotID, r.RepoID, m.Path, m.Language, m.SHA256, m.ByteSize, m.Text).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return errors.New("accepted organization code document differs")
		}
		return nil
	})
}
func (s *Store) replaceOrgCode(ctx context.Context, r *OrgCodeReceipt, st *orgCodeStage) error {
	var safe bool
	if err := s.q().QueryRowContext(ctx, `SELECT (SELECT foreign_keys FROM pragma_foreign_keys)=1 AND NOT EXISTS(SELECT 1 FROM code_documents d JOIN code_snapshots s ON d.snapshot_id=s.id WHERE s.repo_id=? AND d.repo_id<>s.repo_id)`, r.RepoID).Scan(&safe); err != nil {
		return err
	}
	if !safe {
		return errors.New("unsafe archive code ownership or foreign keys")
	}
	err := s.q().QueryRowContext(ctx, `INSERT INTO code_snapshots(repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) VALUES(?,?,?,0,?,?,?) RETURNING id`, r.RepoID, r.sourceRoot(), r.Commit, r.FilesIndexed, r.BytesIndexed, r.AcceptedAt).Scan(&r.SnapshotID)
	if err != nil {
		return err
	}
	stmt, err := s.q().PrepareContext(ctx, `INSERT INTO code_documents(snapshot_id,repo_id,path,language,content_hash,text_content,byte_size,updated_at) VALUES(?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	if err = st.each(ctx, func(m orgcode.Member) error {
		_, e := stmt.ExecContext(ctx, r.SnapshotID, r.RepoID, m.Path, m.Language, m.SHA256, m.Text, m.ByteSize, r.AcceptedAt)
		return e
	}); err != nil {
		return err
	}
	if _, err = s.q().ExecContext(ctx, `update code_snapshots set source_root=?,worktree_dirty=1,indexed_at='' where repo_id=? and id<>? and source_root not in (?,?) and exists(select 1 from analytics_collection_state where name=?||code_snapshots.id)`, OrgCodeRetiredRoot, r.RepoID, r.SnapshotID, OrgCodeRetiredRoot, OrgCodeStageRoot, orgCodeSealPrefix); err != nil {
		return err
	}
	_, err = s.q().ExecContext(ctx, `DELETE FROM code_snapshots WHERE repo_id=? AND id<>? AND source_root NOT IN ('gitcrawl:staged-v1','gitcrawl:retired-v1')`, r.RepoID, r.SnapshotID)
	return err
}
