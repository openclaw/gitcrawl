package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"modernc.org/sqlite"
)

const repoCoveragePrefix = "org_repo_coverage_v1:"

type repoCoverageWitness struct {
	RepositoryID      string `json:"repository_id"`
	RepositoryNodeID  string `json:"repository_node_id"`
	LocalRepoID       string `json:"local_repo_id"`
	Repository        string `json:"repository"`
	Through           string `json:"through"`
	ObservedAt        string `json:"observed_at"`
	ContentObservedAt string `json:"content_observed_at"`
	ContentThrough    string `json:"content_through"`
	Complete          bool   `json:"complete"`
}

// The record-efficient view supplies the effective verified watermark; the
// retained content clocks bind it to the exact coverage row a reader serves.
func (s *Store) currentCoverageWitness(ctx context.Context, r OrgCodeReceipt, grant *orgCodeGrant, now time.Time) (string, error) {
	owner, name, ok := strings.Cut(r.FullName, "/")
	if !ok || owner != r.OrgLogin || name == "" || name == "." || name == ".." || strings.Contains(name, "/") || r.NodeID == "" || len(r.NodeID) > 255 || strings.Trim(r.NodeID, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_+/=-") != "" || !orgCodePositiveID(r.GitHubRepoID) {
		return "", nil
	}
	var w repoCoverageWitness
	var complete int
	err := s.q().QueryRowContext(ctx, `select r.id,coalesce(v.through,''),coalesce(v.observed_at,''),coalesce(v.content_observed_at,''),coalesce(b.through,''),v.complete
  from repositories r join analytics_coverage b on b.repository=r.full_name
  join analytics_coverage_current v on v.repository=b.repository
  where r.full_name=? and r.github_repo_id=? and r.id>0 and b.observed_at=v.content_observed_at and b.complete=v.complete
   and typeof(v.complete)='integer' and v.complete in (0,1)`, r.FullName, r.GitHubRepoID).Scan(&r.RepoID, &w.Through, &w.ObservedAt, &w.ContentObservedAt, &w.ContentThrough, &complete)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	through, e1 := time.Parse(time.RFC3339Nano, w.Through)
	observed, e2 := time.Parse(time.RFC3339Nano, w.ObservedAt)
	base, e3 := time.Parse(time.RFC3339Nano, w.ContentThrough)
	baseAt, e4 := time.Parse(time.RFC3339Nano, w.ContentObservedAt)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || through.After(observed) || base.After(baseAt) || baseAt.After(observed) || observed.After(now) || (complete != 0 && complete != 1) {
		return "", nil
	}
	r.SourceTime = w.ObservedAt
	if _, _, err := s.checkOrgCodeGrant(ctx, r, now, grant); err != nil {
		var storage *sqlite.Error
		if ctx.Err() != nil || errors.As(err, &storage) {
			return "", err
		}
		return "", nil
	}
	w.RepositoryID = r.GitHubRepoID
	w.RepositoryNodeID = r.NodeID
	w.LocalRepoID = strconv.FormatInt(r.RepoID, 10)
	w.Repository = r.FullName
	w.Complete = complete == 1
	data, err := json.Marshal(w)
	return string(data), err
}

// A bounded rotation covers granted repository keys and any prior published
// keys requiring withdrawal. After a restart a new rotation is idempotent.
func (s *Store) AdvanceOrgCoverageWitnesses(ctx context.Context, org string, orgID int64, liveGrant, after string, pageSize int) (string, bool, error) {
	pageSize = max(1, min(16, pageSize))
	var next string
	var more bool
	err := s.WithTx(ctx, func(tx *Store) error {
		supported, err := tx.readerWitnessJournalSupported(ctx)
		if err != nil || !supported {
			return err
		}
		raw, err := tx.AnalyticsState(ctx, "org_watch_public_v1:"+org)
		if err != nil {
			return err
		}
		var grant orgCodeGrant
		admitted := map[string]int{}
		all := map[string]bool{}
		// The watcher's mutex pins the exact live snapshot. A matching generation
		// number alone cannot authorize a different set of repository identities.
		if liveGrant != "" && raw == liveGrant && orgCodeDecode(raw, &grant) == nil && grant.Complete && orgCodePositiveID(grant.Generation) {
			for i, member := range grant.Repositories {
				if orgCodePositiveID(member.ID) {
					key := repoCoveragePrefix + member.ID
					admitted[key] = i
					all[key] = true
				}
			}
		}
		rows, err := tx.q().QueryContext(ctx, "select name from analytics_collection_state where name glob ? and name>? order by name limit ?", repoCoveragePrefix+"*", after, pageSize+1)
		if err != nil {
			return err
		}
		for rows.Next() {
			var key string
			if err = rows.Scan(&key); err != nil {
				rows.Close()
				return err
			}
			all[key] = true
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(all))
		for key := range all {
			if key > after {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		more = len(keys) > pageSize
		if more {
			keys = keys[:pageSize]
		}
		next = ""
		positive := false
		for _, key := range keys {
			next = key
			if !orgCodePositiveID(strings.TrimPrefix(key, repoCoveragePrefix)) {
				continue
			} // Only the documented decimal namespace belongs to this publisher.
			value := ""
			if i, ok := admitted[key]; ok {
				m := grant.Repositories[i]
				scope := OrgCodeReceipt{OrgLogin: org, OrgID: strconv.FormatInt(orgID, 10), GitHubRepoID: m.ID, NodeID: m.Node, FullName: m.Name}
				value, err = tx.currentCoverageWitness(ctx, scope, &grant, time.Now())
				if err != nil {
					return err
				}
			}
			if err = tx.putReaderWitness(ctx, key, value); err != nil {
				return err
			}
			positive = positive || value != ""
		}
		expires, _ := time.Parse(time.RFC3339Nano, grant.Expires)
		if positive && !time.Now().Before(expires) {
			return context.DeadlineExceeded
		}
		return nil
	})
	if err != nil {
		return after, false, err
	}
	if !more {
		next = ""
	}
	return next, more, nil
}
