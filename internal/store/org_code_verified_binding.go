package store

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

var errHeadBinding = errors.New("verified repository owner binding differs from current native evidence")

// No local repository row is required at this point: a newly enrolled repository
// need not have any issues. Pin the complete native grant before waiting for the
// writer lock. A confirmation from a previous grant must never fill this one.
func (s *Store) headBindingGrant(ctx context.Context, r OrgCodeReceipt, observed time.Time) (string, time.Time, error) {
	raw, err := s.AnalyticsState(ctx, "org_watch_public_v1:"+r.OrgLogin)
	if err != nil {
		return "", time.Time{}, err
	}
	var g orgCodeGrant
	if err := orgCodeDecode(raw, &g); err != nil {
		return "", time.Time{}, err
	}
	start, e1 := time.Parse(time.RFC3339Nano, g.Observed)
	end, e2 := time.Parse(time.RFC3339Nano, g.Expires)
	now := time.Now()
	if !g.Complete || g.Schema != "gitcrawl.org-public-grants.v1" || g.OrgID != r.OrgID || g.OrgLogin != r.OrgLogin || !orgCodePositiveID(g.Generation) || e1 != nil || e2 != nil || observed.Before(start) || observed.After(now) || !now.Before(end) || end.Sub(start) > 5*time.Minute {
		return "", time.Time{}, errHeadBinding
	}
	found := false
	for _, v := range g.Repositories {
		if v.ID != r.GitHubRepoID && v.Node != r.NodeID && !strings.EqualFold(v.Name, r.FullName) {
			continue
		}
		if found || v.ID != r.GitHubRepoID || v.Node != r.NodeID || v.Name != r.FullName || v.Visibility != "public" || (v.Membership != "installation" && v.Membership != "public_org") {
			return "", time.Time{}, errHeadBinding
		}
		found = true
	}
	if !found {
		return "", time.Time{}, errHeadBinding
	}
	return raw, end, nil
}

// Only fill absent GitHub owner fields and the optional visibility on older
// public history records. The stable repository tuple and private:false must
// already match. Encoding a repository struct here would
// discard native history payloads (including _graphql) and unrelated owner data.
func headOwnerNeedsInsert(raw string, r OrgCodeReceipt, name string) (bool, error) {
	var m map[string]json.RawMessage
	if err := orgCodeDecode(raw, &m); err != nil {
		return false, err
	}
	// json_insert uses case-sensitive paths. Never convert a case variant or an
	// explicit null into a missing observation. orgCodeDecode rejects duplicate keys.
	canonical := func(m map[string]json.RawMessage, fields string) bool {
		for k := range m {
			for want := range strings.FieldsSeq(fields) {
				if k != want && strings.EqualFold(k, want) {
					return false
				}
			}
		}
		return true
	}
	text := func(v json.RawMessage, want string) bool {
		var got string
		return json.Unmarshal(v, &got) == nil && got == want
	}
	if !canonical(m, "id node_id full_name name private visibility owner") || string(m["id"]) != r.GitHubRepoID || !text(m["node_id"], r.NodeID) || !text(m["full_name"], r.FullName) || string(m["private"]) != "false" || (m["visibility"] != nil && !text(m["visibility"], "public")) || (m["name"] != nil && !text(m["name"], name)) {
		return false, errHeadBinding
	}
	var owner map[string]json.RawMessage
	if v, ok := m["owner"]; ok {
		if json.Unmarshal(v, &owner) != nil || owner == nil || !canonical(owner, "id login type") {
			return false, errHeadBinding
		}
	}
	if (owner["id"] != nil && string(owner["id"]) != r.OrgID) || (owner["login"] != nil && !text(owner["login"], r.OrgLogin)) || (owner["type"] != nil && !text(owner["type"], "Organization")) {
		return false, errHeadBinding
	}
	return m["visibility"] == nil || owner["id"] == nil || owner["login"] == nil || owner["type"] == nil, nil
}

// BindOrgCodeHeadOwner may only be called after the authenticated OrgCodeHead
// response verified this exact public repo, default ref (possibly unborn) and
// Organization owner. This is not a grant, publication, or generic metadata upsert.
func (s *Store) BindOrgCodeHeadOwner(ctx context.Context, orgLogin, orgID, providerID, nodeID, fullName string, observed time.Time) (int64, error) {
	org, name, ok := strings.Cut(fullName, "/")
	if !ok || org != orgLogin || org == "" || name == "" || strings.Contains(name, "/") || !orgCodePositiveID(orgID) || !orgCodePositiveID(providerID) || nodeID == "" || observed.IsZero() || s.queries != nil {
		return 0, errHeadBinding
	}
	r := OrgCodeReceipt{OrgLogin: orgLogin, OrgID: orgID, GitHubRepoID: providerID, NodeID: nodeID, FullName: fullName, SourceTime: observed.UTC().Format(time.RFC3339Nano)}
	db, stop := context.WithTimeout(ctx, orgCodeDBBudget)
	defer stop()
	grant, end, err := s.headBindingGrant(db, r, observed)
	if err != nil {
		return 0, err
	}
	bound, cancel := context.WithDeadline(db, end)
	defer cancel()
	err = s.withTxOnce(bound, func(tx *Store) error {
		if _, err := tx.q().ExecContext(bound, `UPDATE analytics_collection_state SET value=value WHERE 0`); err != nil {
			return err
		}
		check := func() error {
			v, err := tx.AnalyticsState(bound, "org_watch_public_v1:"+orgLogin)
			if err != nil {
				return err
			}
			if v != grant || !time.Now().Before(end) {
				return errHeadBinding
			}
			return bound.Err()
		}
		if err := check(); err != nil {
			return err
		}
		old, err := tx.pinnedRepositoryRow(bound, r, name)
		if err != nil {
			return err
		}
		r.RepoID = old.ID
		ownerNumber, _ := strconv.ParseInt(orgID, 10, 64)
		if r.RepoID == 0 {
			repoNumber, _ := strconv.ParseInt(providerID, 10, 64)
			err = tx.q().QueryRowContext(bound, `INSERT INTO repositories(owner,name,full_name,github_repo_id,raw_json,updated_at) VALUES(?,?,?,?,json_object('id',?,'node_id',?,'full_name',?,'private',json('false'),'visibility','public','owner',json_object('id',?,'login',?,'type','Organization')),?) RETURNING id`, orgLogin, name, fullName, providerID, repoNumber, nodeID, fullName, ownerNumber, orgLogin, r.SourceTime).Scan(&r.RepoID)
		} else {
			missing, e := headOwnerNeedsInsert(old.RawJSON, r, name)
			if e != nil {
				return e
			}
			if missing {
				_, err = tx.q().ExecContext(bound, `UPDATE repositories
                    SET raw_json=json_insert(raw_json,'$.owner.id',?,'$.owner.login',?,
                        '$.owner.type','Organization','$.visibility','public')
                    WHERE id=?`, ownerNumber, orgLogin, r.RepoID)
			}
		}
		if err != nil {
			return err
		}
		if _, _, err = tx.checkOrgCodeAuthority(bound, r, time.Now()); err != nil {
			return err
		}
		return check()
	})
	if err != nil {
		return 0, err
	}
	return r.RepoID, nil
}

// pinnedRepositoryRow is shared by head binding, history and peer checkpoints.
// The caller holds the writer transaction. Every native identity spelling can
// reveal an overlap, but only one exact canonical row is admissible.
func (s *Store) pinnedRepositoryRow(ctx context.Context, r OrgCodeReceipt, name string) (Repository, error) {
	rows, err := s.q().QueryContext(ctx, `SELECT id,owner,name,full_name,coalesce(github_repo_id,''),raw_json
        FROM repositories r WHERE github_repo_id=?1 OR full_name=?2 COLLATE NOCASE
          OR (owner || '/' || name)=?2 COLLATE NOCASE
          OR EXISTS (SELECT 1 FROM json_each(CASE WHEN json_valid(r.raw_json) THEN r.raw_json ELSE '{}' END) f
                     WHERE (lower(f.key)='id' AND CAST(f.value AS TEXT)=?1)
                        OR (lower(f.key)='full_name' AND f.value=?2 COLLATE NOCASE)
                        OR (lower(f.key)='node_id' AND f.value=?3)) LIMIT 2`, r.GitHubRepoID, r.FullName, r.NodeID)
	if err != nil {
		return Repository{}, err
	}
	defer rows.Close()
	var old Repository
	for rows.Next() {
		if old.ID != 0 {
			return Repository{}, errHeadBinding
		}
		if err := rows.Scan(&old.ID, &old.Owner, &old.Name, &old.FullName, &old.GitHubRepoID, &old.RawJSON); err != nil {
			return Repository{}, err
		}
		if old.ID <= 0 || old.Owner != r.OrgLogin || old.Name != name || old.FullName != r.FullName || old.GitHubRepoID != r.GitHubRepoID {
			return Repository{}, errHeadBinding
		}
	}
	if err := rows.Err(); err != nil {
		return Repository{}, err
	}
	return old, rows.Close()
}

// OrgCodeHeadOwnerMissing uses the same conservative repairability test as an
// authenticated default-head bind. A conflicting tuple is never an opportunity
// to fetch and reassign a local row.
func (s *Store) OrgCodeHeadOwnerMissing(ctx context.Context, org, orgID, id, node, full string, local int64) (bool, error) {
	owner, name, ok := strings.Cut(full, "/")
	if !ok || owner != org {
		return false, errHeadBinding
	}
	r := OrgCodeReceipt{OrgLogin: org, OrgID: orgID, GitHubRepoID: id, NodeID: node, FullName: full}
	row, e := s.pinnedRepositoryRow(ctx, r, name)
	if e != nil {
		return false, e
	}
	if row.ID != local {
		return false, errHeadBinding
	}
	return headOwnerNeedsInsert(row.RawJSON, r, name)
}
