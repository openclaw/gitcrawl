package store

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
)

// WritePinnedOrgHistoryRepo is only for an org-scoped history transaction.
// Keep head binding as a separately owned fact: history may repeat previously
// bound owner fields only after the provider returned that exact tuple anew.
// A history check alone never completes an absent owner or advances a head,
// manifest, grant or inbox. Empty-peer checkpoints only seed missing rows.
func (s *Store) WritePinnedOrgHistoryRepo(ctx context.Context, repo Repository, node string, orgID int64, recordCheck, seedOnly bool) (int64, error) {
	if s.queries == nil || orgID <= 0 || !orgCodePositiveID(repo.GitHubRepoID) || node == "" || repo.Owner == "" || repo.Name == "" || strings.ContainsAny(repo.Owner+repo.Name, "/") || repo.FullName != repo.Owner+"/"+repo.Name {
		return 0, errHeadBinding
	}
	pin := OrgCodeReceipt{OrgID: strconv.FormatInt(orgID, 10), OrgLogin: repo.Owner, GitHubRepoID: repo.GitHubRepoID, NodeID: node, FullName: repo.FullName}
	missing, e := headOwnerNeedsInsert(repo.RawJSON, pin, repo.Name)
	if e != nil || missing != seedOnly {
		return 0, errHeadBinding
	}
	if seedOnly {
		var seed map[string]json.RawMessage
		if e = json.Unmarshal([]byte(repo.RawJSON), &seed); e != nil || len(seed) != 5 || seed["owner"] != nil || string(seed["visibility"]) != `"public"` {
			return 0, errHeadBinding
		}
	}
	old, e := s.checkPinnedHistoryIdentity(ctx, pin, repo.Name)
	if e != nil {
		return 0, e
	}
	if seedOnly {
		if old.ID != 0 {
			return old.ID, nil
		}
		id, _, err := s.writeRepositoryContent(ctx, repo)
		return id, err // No provider observation.
	}
	var prior struct {
		Owner map[string]json.RawMessage `json:"owner"`
	}
	if old.ID != 0 {
		if e = json.Unmarshal([]byte(old.RawJSON), &prior); e != nil {
			return 0, e
		}
	}
	// The immutable check receipt uses the unmodified provider projection; the
	// local authority row contains at most the fields already owned by head.
	evidence := repo
	if prior.Owner["id"] == nil || prior.Owner["type"] == nil || prior.Owner["login"] == nil {
		var m map[string]json.RawMessage
		if e = json.Unmarshal([]byte(repo.RawJSON), &m); e != nil {
			return 0, e
		}
		var owner map[string]json.RawMessage
		if e = json.Unmarshal(m["owner"], &owner); e != nil {
			return 0, e
		}
		for k := range owner {
			if prior.Owner[k] == nil {
				delete(owner, k)
			}
		}
		delete(m, "owner")
		if len(owner) > 0 {
			m["owner"], e = json.Marshal(owner)
			if e != nil {
				return 0, e
			}
		}
		raw, e := json.Marshal(m)
		if e != nil {
			return 0, e
		}
		repo.RawJSON = string(raw)
	}
	id, _, e := s.writeRepositoryContent(ctx, repo)
	if e == nil && s.recordChecks && recordCheck {
		e = s.recordRepositoryCheck(ctx, id, evidence)
	}
	return id, e
}

// CheckPinnedHistoryCheckpoint admits a missing repository (discovery may be
// first) or one consistent row; it cannot seed a row or record an observation.
func (s *Store) CheckPinnedHistoryCheckpoint(ctx context.Context, full, id, node string, orgID int64) error {
	owner, name, ok := strings.Cut(full, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") || !orgCodePositiveID(id) || node == "" || orgID <= 0 {
		return errHeadBinding
	}
	_, err := s.checkPinnedHistoryIdentity(ctx, OrgCodeReceipt{OrgLogin: owner, OrgID: strconv.FormatInt(orgID, 10), FullName: full, GitHubRepoID: id, NodeID: node}, name)
	return err
}
func (s *Store) checkPinnedHistoryIdentity(ctx context.Context, pin OrgCodeReceipt, name string) (Repository, error) {
	if s.queries == nil {
		return Repository{}, errHeadBinding
	}
	// Upgrade the transaction before checking overlaps, including a missing row.
	if _, err := s.q().ExecContext(ctx, `UPDATE repositories SET id=id WHERE 0`); err != nil {
		return Repository{}, err
	}
	old, err := s.pinnedRepositoryRow(ctx, pin, name)
	if err == nil && old.ID != 0 {
		_, err = headOwnerNeedsInsert(old.RawJSON, pin, name)
	}
	return old, err
}
