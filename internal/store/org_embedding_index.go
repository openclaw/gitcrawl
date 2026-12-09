package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const OrgInputProofMode = "native_embed_ordered_proof_v1"
const nativeInputIndexName = "org_native_comments_input_order_v1"
const nativeInputIndexSQL = "CREATE INDEX org_native_comments_input_order_v1 ON comments(thread_id,created_at_gh,id) WHERE is_bot=0 AND deleted_at IS NULL"

const nativeInputCookieKey = "native_embed_proof_attested_cookie_v1"

func (s *Store) inputDependencyABI(ctx context.Context) error {
	v, e := checkedChangeContractVersion(ctx, s.q())
	if e != nil || v != ChangeContractVersionHistory {
		return errors.New("ordered native input proof requires v4")
	}
	for _, spec := range changeContractSpecsForVersion(v) {
		switch spec.id {
		case 10, 12, 13, 15, 49:
			if spec.mode != ChangeContractModeRows {
				return errors.New("ordered input dependency is not keyed")
			}
			registered, e := mirrorContractTableCurrent(ctx, s.q(), spec)
			if e != nil || !registered {
				return errors.New("ordered input dependency catalog mismatch")
			}
			armed, e := changeContractTableArmed(ctx, s.q(), spec.name)
			if e != nil || !armed {
				return errors.New("ordered input dependency hook mismatch")
			}
		}
	}
	return nil
}
func (s *Store) inputGuardCookie(ctx context.Context) (int64, error) {
	if e := s.inputDependencyABI(ctx); e != nil {
		return 0, e
	}
	var has bool
	e := s.q().QueryRowContext(ctx, `select exists(select 1 from analytics_collection_state where name=? or name glob ? or name glob ?) or exists(select 1 from sqlite_schema where type='trigger' and name glob ?)`, OrgCodePagingMode, orgCodeSealPrefix+"*", orgCodePageKey+"*", orgCodeGuardPrefix+"*").Scan(&has)
	if e != nil {
		return 0, e
	}
	if has {
		return s.orgCodeGuardCookie(ctx)
	}
	return s.inboxCookie(ctx)
}
func (s *Store) EnableOrgInputProof(ctx context.Context) error {
	return s.withTxOnce(ctx, func(tx *Store) error {
		if _, e := tx.q().ExecContext(ctx, "update analytics_collection_state set value=value where 0"); e != nil {
			return e
		}
		before, e := tx.inputGuardCookie(ctx)
		if e != nil {
			return e
		}
		pinned, e := tx.inboxPinnedOpen(ctx)
		if e != nil || !pinned {
			return errors.New("verified enrolled source required for ordered input proof")
		}
		var index string
		e = tx.q().QueryRowContext(ctx, "select sql from sqlite_schema where type='index' and name=?", nativeInputIndexName).Scan(&index)
		if e == nil {
			if index != nativeInputIndexSQL {
				return errors.New("input chronology index differs")
			}
			mode, e := tx.AnalyticsState(ctx, OrgInputProofMode)
			stamp, se := tx.AnalyticsState(ctx, nativeInputCookieKey)
			if e != nil || se != nil || stamp != strconv.FormatInt(before, 10) || mode != "enabled" {
				return errors.New("unreconciled source chronology index")
			}
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		after, e := tx.advanceInputSchema(ctx, before, nativeInputIndexSQL)
		if e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(ctx, nativeInputCookieKey, strconv.FormatInt(after, 10)); e != nil {
			return e
		}
		return tx.SetAnalyticsState(ctx, OrgInputProofMode, "enabled")
	})
}

// Both callers change exactly one catalog object unrelated to stored code or
// vectors. Rebind the physical cookie only after proving the existing seals.
func (tx *Store) advanceInputSchema(ctx context.Context, before int64, ddl string) (int64, error) {
	type binding struct {
		key, value string
		repo       int64
	}
	var records []binding
	rows, e := tx.q().QueryContext(ctx, "select name,value from analytics_collection_state where name glob ? or name glob ? order by name", orgCodeSealPrefix+"*", orgCodePageKey+"*")
	if e != nil {
		return 0, e
	}
	for rows.Next() {
		var x binding
		if e = rows.Scan(&x.key, &x.value); e != nil {
			rows.Close()
			return 0, e
		}
		records = append(records, x)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return 0, e
	}
	for i, x := range records {
		if strings.HasPrefix(x.key, orgCodeSealPrefix) {
			var seal orgCodePageSeal
			if orgCodeDecode(x.value, &seal) != nil || seal.Cookie != before || seal.Receipt.SnapshotID <= 0 || x.key != fmt.Sprintf("%s%d", orgCodeSealPrefix, seal.Receipt.SnapshotID) {
				return 0, errors.New("pre-existing file seal requires owner reconciliation")
			}
			r := seal.Receipt
			ok, e := VerifyOrgCodePageSeal(ctx, tx.q(), r)
			if e != nil || !ok {
				return 0, errors.New("pre-existing file seal lost source continuity")
			}
			var origin string
			var repo int64
			if e = tx.q().QueryRowContext(ctx, "select source_root,repo_id from code_snapshots where id=?", r.SnapshotID).Scan(&origin, &repo); e != nil || repo != r.RepoID {
				return 0, errors.New("file seal owner mismatch")
			}
			if origin != OrgCodeRetiredRoot {
				var pointer OrgCodeReceipt
				found, e := tx.readOrgCodeRecord(ctx, OrgCodeManifestPrefix+r.GitHubRepoID, &pointer)
				if e != nil || !found || pointer != r || origin != r.sourceRoot() {
					return 0, errors.New("current file pointer changed before input index transition")
				}
			}
			records[i].repo = repo
		} else {
			var state orgPageState
			if orgCodeDecode(x.value, &state) != nil || state.Cookie != before || state.Snapshot <= 0 || state.RepoID <= 0 || x.key != orgCodePageKey+state.Head.RepoID {
				return 0, errors.New("staged file cursor lost continuity")
			}
			var ok bool
			e = tx.q().QueryRowContext(ctx, "select exists(select 1 from code_snapshots where id=? and repo_id=? and source_root=? and git_sha=? and file_count=? and byte_count=?)", state.Snapshot, state.RepoID, OrgCodeStageRoot, state.Head.Commit, state.Files, state.Bytes).Scan(&ok)
			if e != nil || !ok {
				return 0, errors.New("staged page archive ownership mismatch")
			}
			records[i].repo = state.RepoID
		}
	}
	if _, e = tx.q().ExecContext(ctx, ddl); e != nil {
		return 0, e
	}
	after, e := tx.inputGuardCookie(ctx)
	if e != nil || after != before+1 {
		return 0, errors.New("unexpected protected source schema transition")
	}
	for _, x := range records {
		if e = tx.beginOrgCodeWrite(ctx, x.repo); e != nil {
			return 0, e
		}
		res, e := tx.q().ExecContext(ctx, "update analytics_collection_state set value=json_set(value,'$.Cookie',?) where name=? and value=? and json_extract(value,'$.Cookie')=?", after, x.key, x.value, before)
		if e != nil {
			return 0, e
		}
		n, e := res.RowsAffected()
		if e != nil || n != 1 {
			return 0, errors.New("file state moved during protected source DDL")
		}
		if e = tx.endOrgCodeWrite(ctx, x.repo); e != nil {
			return 0, e
		}
	}
	if _, e = tx.q().ExecContext(ctx, "update analytics_collection_state set value=json_set(value,'$.Cookie',?) where name glob 'native_embed_inbox_v1:p:*' and json_extract(value,'$.Cookie')=?", after, before); e != nil {
		return 0, e
	}
	if _, e = tx.inboxPinnedOpen(ctx); e != nil {
		return 0, e
	}
	for _, x := range records {
		raw, e := tx.AnalyticsState(ctx, x.key)
		if e != nil {
			return 0, e
		}
		var a, b map[string]json.RawMessage
		if json.Unmarshal([]byte(x.value), &a) != nil || json.Unmarshal([]byte(raw), &b) != nil || string(b["Cookie"]) != strconv.FormatInt(after, 10) {
			return 0, errors.New("post-DDL state receipt invalid")
		}
		delete(a, "Cookie")
		delete(b, "Cookie")
		beforeData, _ := json.Marshal(a)
		afterData, _ := json.Marshal(b)
		if string(beforeData) != string(afterData) {
			return 0, errors.New("source DDL changed file state beyond its schema cookie")
		}
	}
	return after, nil
}
