package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"
)

const OrgCodeUnbornPrefix = "org_code_unborn_v1:"
const orgCodeUnbornSchema = "gitcrawl.org-code-unborn.v1"

// An observed empty repository has no commit, tree, manifest or code snapshot.
// This marker records ordering and provenance only; it is never authority.
type OrgCodeUnborn struct {
	Schema          string `json:"schema"`
	Status          string `json:"status"`
	OrgLogin        string `json:"org_login"`
	OrgID           string `json:"org_id"`
	GitHubRepoID    string `json:"github_repo_id"`
	NodeID          string `json:"node_id"`
	FullName        string `json:"full_name"`
	RepoID          int64  `json:"repo_id"`
	GrantGeneration string `json:"grant_generation"`
	SourceTime      string `json:"source_time"`
}

// Do not conflate a present empty/malformed value with an absent key. Receipts
// are versioned, written with all fields (including counts that can be zero).
func (s *Store) readOrgCodeRecord(ctx context.Context, key string, out any) (bool, error) {
	var raw string
	err := s.q().QueryRowContext(ctx, `SELECT value FROM analytics_collection_state WHERE name=?`, key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var fields map[string]json.RawMessage
	if err = orgCodeDecode(raw, &fields); err != nil {
		return false, err
	}
	t := reflect.TypeOf(out).Elem()
	for i := 0; i < t.NumField(); i++ {
		name, option, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		raw, found := fields[name]
		if !found && option == "omitempty" {
			continue
		}
		if !found || string(raw) == "null" {
			return false, errors.New("incomplete organization code receipt")
		}
		if name == "publication" && string(raw) != `"paged-v1"` {
			return false, errors.New("invalid file publication provenance")
		}
		delete(fields, name)
	}
	if len(fields) != 0 {
		return false, errors.New("unexpected organization code receipt fields")
	}
	if err = json.Unmarshal([]byte(raw), out); err != nil {
		return false, err
	}
	return true, nil
}

func unbornFor(r OrgCodeReceipt) OrgCodeUnborn {
	return OrgCodeUnborn{Schema: orgCodeUnbornSchema, Status: "unborn", OrgLogin: r.OrgLogin, OrgID: r.OrgID, GitHubRepoID: r.GitHubRepoID, NodeID: r.NodeID, FullName: r.FullName, RepoID: r.RepoID, GrantGeneration: r.GrantGeneration, SourceTime: r.SourceTime}
}

func (s *Store) priorOrgCodeUnborn(ctx context.Context, r OrgCodeReceipt) (OrgCodeUnborn, time.Time, bool, error) {
	var u OrgCodeUnborn
	found, err := s.readOrgCodeRecord(ctx, OrgCodeUnbornPrefix+r.GitHubRepoID, &u)
	if err != nil || !found {
		return u, time.Time{}, found, err
	}
	expected := unbornFor(r)
	expected.SourceTime = u.SourceTime
	expected.GrantGeneration = u.GrantGeneration
	at, err := time.Parse(time.RFC3339Nano, u.SourceTime)
	if err != nil || at.IsZero() || u != expected || !orgCodePositiveID(u.GrantGeneration) {
		return u, time.Time{}, false, errors.New("invalid prior organization code unborn observation")
	}
	return u, at, true, nil
}

// Called inside the manifest publication's checked writer transaction BEFORE
// replacing any state. A failed replacement rolls back the deletion as well.
func (s *Store) supersedeOrgCodeUnborn(ctx context.Context, r OrgCodeReceipt) error {
	if s.queries == nil {
		return errors.New("superseding unborn requires a publication transaction")
	}
	_, prior, found, err := s.priorOrgCodeUnborn(ctx, r)
	if err != nil || !found {
		return err
	}
	source, err := time.Parse(time.RFC3339Nano, r.SourceTime)
	if err != nil || !source.After(prior) {
		return errors.New("manifest does not supersede verified unborn observation")
	}
	var conflict bool
	if err = s.q().QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM analytics_collection_state WHERE name=?)`, OrgCodeManifestPrefix+r.GitHubRepoID).Scan(&conflict); err != nil {
		return err
	}
	if conflict {
		return errors.New("conflicting accepted manifest and unborn observation")
	}
	_, err = s.q().ExecContext(ctx, `DELETE FROM analytics_collection_state WHERE name=?`, OrgCodeUnbornPrefix+r.GitHubRepoID)
	return err
}

func (s *Store) checkOrgCodePriorManifest(ctx context.Context, r OrgCodeReceipt, source time.Time, hasMarker bool) error {
	var p OrgCodeReceipt
	found, err := s.readOrgCodeRecord(ctx, OrgCodeManifestPrefix+r.GitHubRepoID, &p)
	if err != nil || !found {
		return err
	}
	at, e1 := time.Parse(time.RFC3339Nano, p.SourceTime)
	accepted, e2 := time.Parse(time.RFC3339Nano, p.AcceptedAt)
	bound := p.OrgLogin == r.OrgLogin && p.OrgID == r.OrgID && p.GitHubRepoID == r.GitHubRepoID &&
		p.NodeID == r.NodeID && p.FullName == r.FullName && p.RepoID == r.RepoID && p.SnapshotID > 0
	hashes := (len(p.Commit) == 40 || len(p.Commit) == 64) && orgCodeHex(p.Commit, len(p.Commit)) &&
		orgCodeHex(p.Tree, len(p.Commit)) && orgCodeHex(p.ManifestSHA256, 64)
	counts := p.SkippedLarge >= 0 && p.SkippedBinary >= 0 && p.SkippedNonRegular >= 0 &&
		(p.Status == "complete" && p.FilesIndexed > 0 && p.BytesIndexed >= 0 ||
			p.Status == "complete_empty" && p.FilesIndexed == 0 && p.BytesIndexed == 0)
	if hasMarker || p.Schema != orgCodeReceiptSchema || !bound || !hashes || !counts || p.Branch == "" ||
		!orgCodePositiveID(p.GrantGeneration) || e1 != nil || at.IsZero() || e2 != nil || accepted.IsZero() {
		return errors.New("invalid prior organization code manifest")
	}
	if !source.After(at) {
		return errors.New("unborn observation does not supersede accepted manifest")
	}
	var ok bool
	if err = s.q().QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM code_snapshots WHERE id=? AND repo_id=? AND source_root=? AND git_sha=? AND indexed_at=? AND file_count=? AND byte_count=? AND worktree_dirty=0)`, p.SnapshotID, r.RepoID, p.sourceRoot(), p.Commit, p.AcceptedAt, p.FilesIndexed, p.BytesIndexed).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return errors.New("prior organization code snapshot binding differs")
	}
	return nil
}

// PublishOrgCodeUnborn invalidates only this verified public repository's derived
// code index. Call only for an explicit empty repository with a null default ref.
func (s *Store) PublishOrgCodeUnborn(ctx context.Context, orgLogin, orgID string, localRepoID int64, providerID, nodeID, fullName string, sourceTime time.Time) error {
	if IsIncumbentOrgCodeRepo(providerID) {
		return errors.New("repository belongs to the incumbent code publisher")
	}
	org, name, ok := strings.Cut(fullName, "/")
	if !ok || org != orgLogin || org == "" || name == "" || strings.Contains(name, "/") || !orgCodePositiveID(orgID) || !orgCodePositiveID(providerID) || localRepoID <= 0 || nodeID == "" || sourceTime.IsZero() || s.queries != nil {
		return errors.New("invalid organization code unborn publication")
	}
	r := OrgCodeReceipt{OrgLogin: orgLogin, OrgID: orgID, RepoID: localRepoID, GitHubRepoID: providerID, NodeID: nodeID, FullName: fullName, SourceTime: sourceTime.UTC().Format(time.RFC3339Nano)}
	db, stop := context.WithTimeout(ctx, orgCodeDBBudget)
	defer stop()
	generation, expiry, err := s.checkOrgCodeAuthority(db, r, time.Now())
	if err != nil {
		return err
	}
	r.GrantGeneration = generation
	bound, cancel := context.WithDeadline(db, expiry)
	defer cancel()
	return s.withOptionalOrgCodeTx(bound, localRepoID, func(tx *Store) error {
		if _, err := tx.q().ExecContext(bound, `UPDATE analytics_collection_state SET value=value WHERE 0`); err != nil {
			return err
		}
		check := func() error {
			gen, _, err := tx.checkOrgCodeAuthority(bound, r, time.Now())
			if err != nil {
				return err
			}
			if gen != generation {
				return errors.New("organization grant generation changed")
			}
			return bound.Err()
		}
		if err := check(); err != nil {
			return err
		}
		prior, at, found, err := tx.priorOrgCodeUnborn(bound, r)
		if err != nil {
			return err
		}
		if found && sourceTime.Before(at) {
			return errors.New("stale organization code unborn observation")
		}
		if err = tx.checkOrgCodePriorManifest(bound, r, sourceTime, found); err != nil {
			return err
		}
		// Refuse cross-repo or orphaned ownership even if a corrupt legacy writer
		// previously bypassed FK enforcement. Only repo-bound cascades are permitted.
		var safe bool
		if err = tx.q().QueryRowContext(bound, `SELECT (SELECT foreign_keys FROM pragma_foreign_keys)=1 AND NOT EXISTS(SELECT 1 FROM code_documents d JOIN code_snapshots s ON d.snapshot_id=s.id WHERE s.repo_id=? AND d.repo_id<>s.repo_id) AND NOT EXISTS(SELECT 1 FROM code_documents d WHERE d.repo_id=? AND NOT EXISTS(SELECT 1 FROM code_snapshots s WHERE s.repo_id=d.repo_id AND s.id=d.snapshot_id))`, localRepoID, localRepoID).Scan(&safe); err != nil {
			return err
		}
		if !safe {
			return errors.New("unsafe organization code snapshot ownership")
		}
		if _, err = tx.q().ExecContext(bound, `update code_snapshots set source_root=?,worktree_dirty=1,indexed_at='' where repo_id=? and (file_count>? or source_root=? or exists(select 1 from analytics_collection_state a where a.name='org_code_paged_seal_v1:'||code_snapshots.id)) and exists(select 1 from analytics_collection_state where name='org_code_paging_mode_v1' and value in ('enabled','paused'))`, OrgCodeRetiredRoot, localRepoID, orgCodePageRows, OrgCodeStageRoot); err != nil {
			return err
		}
		if _, err = tx.q().ExecContext(bound, "delete from analytics_collection_state where name=?", orgCodePageKey+providerID); err != nil {
			return err
		}
		if _, err = tx.q().ExecContext(bound, `DELETE FROM code_snapshots WHERE repo_id=? and source_root<>?`, localRepoID, OrgCodeRetiredRoot); err != nil {
			return err
		}
		if _, err = tx.q().ExecContext(bound, `DELETE FROM analytics_collection_state WHERE name=?`, OrgCodeManifestPrefix+providerID); err != nil {
			return err
		}
		next := unbornFor(r)
		if !found || next != prior {
			v, err := json.Marshal(next)
			if err != nil {
				return err
			}
			if err = tx.SetAnalyticsState(bound, OrgCodeUnbornPrefix+providerID, string(v)); err != nil {
				return err
			}
		}
		return check()
	})
}
