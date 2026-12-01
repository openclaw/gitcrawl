package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
)

type ClusterThreadIdentity struct {
	ID       int64
	Number   int
	Kind     string
	GitHubID string
}

type RetainedClusterIdentities struct {
	Groups  []ClusterIdentityMetadata
	Threads []ClusterThreadIdentity
	SHA256  string
}

// ReadRetainedClusterIdentities retains the fields the existing quarantine
// planner uses. Both membership and its GitHub identity come from one snapshot.
func ReadRetainedClusterIdentities(ctx context.Context, path, repository, githubID string, limits NativeReportLimits) (RetainedClusterIdentities, error) {
	var out RetainedClusterIdentities
	if limits.MaxRows <= 0 || limits.MaxBytes <= 0 {
		return out, ErrNativeReportLimit
	}
	file, err := NativeReportFileIdentity(path)
	if err != nil {
		return out, err
	}
	source, err := OpenReadOnly(ctx, path)
	if err != nil {
		return out, err
	}
	defer source.Close()
	tx, err := source.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	repoID, err := retainedPublicClusterRepositoryID(ctx, tx, repository, githubID)
	if err != nil {
		return out, err
	}
	bound := &Store{db: source.db, queries: tx, path: path}
	budget := clusterContextBudget{limits: limits}
	if err := budget.preflight(ctx, tx, `cluster_groups g WHERE g.repo_id=?`, `64+length(CAST(g.stable_key AS BLOB))`, repoID); err != nil {
		return out, err
	}
	// The planner derives curation through counts and existence checks. Charge
	// those rows too, without reading or transferring their private reason text.
	for _, scope := range []string{
		`cluster_memberships m JOIN cluster_groups g ON g.id=m.cluster_id WHERE g.repo_id=?`,
		`cluster_overrides x JOIN cluster_groups g ON g.id=x.cluster_id WHERE g.repo_id=? AND x.repo_id=g.repo_id`,
		`cluster_closures x JOIN cluster_groups g ON g.id=x.cluster_id WHERE g.repo_id=? AND x.actor_kind='local'`,
		`cluster_aliases x JOIN cluster_groups g ON g.id=x.cluster_id WHERE g.repo_id=?`,
	} {
		if err := budget.preflight(ctx, tx, scope, `32`, repoID); err != nil {
			return out, err
		}
	}
	out.Groups, err = bound.ClusterIdentityMetadata(ctx, repoID)
	if err != nil {
		return RetainedClusterIdentities{}, err
	}
	wanted := map[int64]bool{}
	for _, group := range out.Groups {
		if group.Representative > 0 {
			wanted[group.Representative] = true
		}
		for _, id := range group.ActiveMembers {
			wanted[id] = true
		}
		for _, id := range group.LocalRemoved {
			wanted[id] = true
		}
	}
	out.Threads = make([]ClusterThreadIdentity, 0, len(wanted))
	for chunk := range slices.Chunk(sortedClusterIDs(wanted), 250) {
		args := make([]any, 1, len(chunk)+1)
		args[0] = repoID
		for _, id := range chunk {
			args = append(args, id)
		}
		from := `threads WHERE repo_id=? AND id IN (?` + strings.Repeat(",?", len(chunk)-1) + `)`
		if err := budget.preflight(ctx, tx, from, `32+length(CAST(kind AS BLOB))+length(CAST(github_id AS BLOB))`, args...); err != nil {
			return RetainedClusterIdentities{}, err
		}
		rows, err := tx.QueryContext(ctx, `SELECT id,number,kind,github_id FROM `+from+` ORDER BY id`, args...)
		if err != nil {
			return RetainedClusterIdentities{}, err
		}
		for rows.Next() {
			var row ClusterThreadIdentity
			if err := rows.Scan(&row.ID, &row.Number, &row.Kind, &row.GitHubID); err != nil {
				rows.Close()
				return RetainedClusterIdentities{}, err
			}
			out.Threads = append(out.Threads, row)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return RetainedClusterIdentities{}, err
		}
	}
	if len(out.Threads) != len(wanted) {
		return RetainedClusterIdentities{}, ErrNativeClusterContext
	}
	after, err := NativeReportFileIdentity(path)
	if err != nil || after != file {
		return RetainedClusterIdentities{}, ErrNativeClusterContext
	}
	if err := ctx.Err(); err != nil {
		return RetainedClusterIdentities{}, err
	}
	raw, err := json.Marshal(struct {
		Repository, GitHubID string
		Groups               []ClusterIdentityMetadata
		Threads              []ClusterThreadIdentity
	}{strings.ToLower(repository), githubID, out.Groups, out.Threads})
	if err != nil {
		return RetainedClusterIdentities{}, err
	}
	if int64(len(raw)) > limits.MaxBytes {
		return RetainedClusterIdentities{}, ErrNativeReportLimit
	}
	out.SHA256 = clusterHash(raw)
	return out, nil
}
