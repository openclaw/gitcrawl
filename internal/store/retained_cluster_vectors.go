package store

import (
	"context"
	"database/sql"
	"errors"
)

type RetainedClusterVectorRef struct {
	Number int
	Kind   string
	Hash   string
}

// WalkRetainedClusterVectors reads exact matches from one existing SQLite
// snapshot. Repository IDs are provider identities because local row IDs may
// differ from the PostgreSQL publication. The database must stay in place.
func WalkRetainedClusterVectors(ctx context.Context, path, repository, githubID, basis, provider, model string, dimensions int, refs []RetainedClusterVectorRef, visit func(string, []float64) error) error {
	if len(refs) > 10000 || dimensions < 1 || dimensions > 4096 {
		return ErrNativeReportLimit
	}
	file, err := NativeReportFileIdentity(path)
	if err != nil {
		return err
	}
	source, err := OpenReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer source.Close()
	tx, err := source.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	repoID, err := retainedPublicClusterRepositoryID(ctx, tx, repository, githubID)
	if err != nil {
		return err
	}
	query, err := tx.PrepareContext(ctx, `SELECT CASE WHEN length(CAST(v.vector_json AS BLOB)) <= ? THEN v.vector_json END
 FROM threads t JOIN thread_vectors v ON v.thread_id=t.id
 WHERE t.repo_id=? AND t.number=? AND t.kind=? AND v.basis=? AND v.model=?
 AND v.dimensions=? AND v.vector_backend=? AND v.content_hash=?`)
	if err != nil {
		return err
	}
	defer query.Close()
	for _, ref := range refs {
		var raw []byte
		err := query.QueryRowContext(ctx, dimensions*32+2, repoID, ref.Number, ref.Kind, basis, model, dimensions, provider, ref.Hash).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		values, err := decodeStoredVector(raw)
		if err != nil {
			return err
		}
		if err := visit(ref.Hash, values); err != nil {
			return err
		}
	}
	after, err := NativeReportFileIdentity(path)
	if err != nil || after != file {
		return ErrNativeReportSource
	}
	return ctx.Err()
}

func retainedPublicClusterRepositoryID(ctx context.Context, tx *sql.Tx, repository, githubID string) (int64, error) {
	var id int64
	err := tx.QueryRowContext(ctx, `SELECT min(id) FROM repositories WHERE full_name=? COLLATE NOCASE AND github_repo_id=?
 AND CASE WHEN json_valid(raw_json) THEN json_type(raw_json,'$.private')='false'
 AND COALESCE(json_extract(raw_json,'$.visibility'),'public')='public' ELSE 0 END HAVING count(*)=1`, repository, githubID).Scan(&id)
	return id, err
}
