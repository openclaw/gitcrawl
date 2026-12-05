package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const OrgCodePagingMode = "org_code_paging_mode_v1"
const orgCodePagedPublication = "paged-v1"
const orgCodeGate = "org_code_page_writer_v1"
const orgCodeSealPrefix = "org_code_paged_seal_v1:"
const orgCodeGuardPrefix = "org_file_page_guard_v1_"

type orgCodeGuard struct{ name, sql string }

func orgCodeGuards() []orgCodeGuard {
	var guards []orgCodeGuard
	for _, table := range []string{"code_snapshots", "code_documents"} {
		for _, verb := range []string{"insert", "update", "delete"} {
			refs := []string{"NEW"}
			if verb == "update" {
				refs = []string{"OLD", "NEW"}
			} else if verb == "delete" {
				refs = []string{"OLD"}
			}
			var denied []string
			for _, ref := range refs {
				snap := ref + ".id"
				protected := ref + ".source_root in ('" + OrgCodeStageRoot + "','" + OrgCodeRetiredRoot + "')"
				if table == "code_documents" {
					snap = ref + ".snapshot_id"
					protected = "exists(select 1 from code_snapshots where id=" + snap + " and source_root in ('" + OrgCodeStageRoot + "','" + OrgCodeRetiredRoot + "'))"
				}
				sealed := "exists(select 1 from analytics_collection_state where name='" + orgCodeSealPrefix + "'||" + snap + ")"
				gate := "not exists(select 1 from analytics_collection_state where name='" + orgCodeGate + "' and value=cast(" + ref + ".repo_id as text))"
				deny := "((" + protected + " or " + sealed + ") and " + gate + ")"
				if table == "code_documents" && ref == "NEW" {
					deny += " or ((" + protected + " or " + sealed + ") and not exists(select 1 from code_snapshots where id=" + snap + " and repo_id=NEW.repo_id))"
				}
				denied = append(denied, "("+deny+")")
			}
			n := orgCodeGuardPrefix + table + "_" + verb
			sql := "CREATE TRIGGER " + n + " BEFORE " + strings.ToUpper(verb) + " ON " + table + " WHEN " + strings.Join(denied, " or ") + " BEGIN SELECT RAISE(ABORT,'protected organization code snapshot'); END"
			guards = append(guards, orgCodeGuard{n, sql})
		}
	}
	for _, verb := range []string{"insert", "update", "delete"} {
		refs := []string{"NEW"}
		if verb == "delete" {
			refs = []string{"OLD"}
		} else if verb == "update" {
			refs = []string{"OLD", "NEW"}
		}
		denied := []string{}
		for _, ref := range refs {
			stage := ref + ".name glob '" + orgCodePageKey + "*'"
			seal := ref + ".name glob '" + orgCodeSealPrefix + "*'"
			owner := "case when " + stage + " then json_extract(" + ref + ".value,'$.RepoID') when " + seal + " then json_extract(" + ref + ".value,'$.Receipt.repo_id') end"
			denied = append(denied, "(("+stage+" or "+seal+") and not exists(select 1 from analytics_collection_state where name='"+orgCodeGate+"' and value=cast("+owner+" as text)))")
		}
		n := orgCodeGuardPrefix + "state_" + verb
		guards = append(guards, orgCodeGuard{n, "CREATE TRIGGER " + n + " BEFORE " + strings.ToUpper(verb) + " ON analytics_collection_state WHEN " + strings.Join(denied, " or ") + " BEGIN SELECT RAISE(ABORT,'protected organization file checkpoint'); END"})
	}
	return guards
}

// Published code depends on these three keyed journal families. Attest their
// real DDL as well as their catalog rows before arming or using the publisher.
func orgCodePagingJournal(ctx context.Context, q changeContractExec) error {
	version, err := checkedChangeContractVersion(ctx, q)
	if err != nil || version != ChangeContractVersionHistory {
		return errors.New("file paging requires an intact v4 journal")
	}
	for _, spec := range []changeContractTableSpec{{36, "code_snapshots", ChangeContractModeRows}, {37, "code_documents", ChangeContractModeRows}, {50, "analytics_collection_state", ChangeContractModeRows}} {
		registered, err := mirrorContractTableCurrent(ctx, q, spec)
		if err != nil || !registered {
			return errors.New("file paging journal catalog mismatch")
		}
		armed, err := changeContractTableArmed(ctx, q, spec.name)
		if err != nil || !armed {
			return errors.New("file paging journal trigger mismatch")
		}
	}
	return nil
}

var ErrOrgCodeFileSealStale = errors.New("file seal schema cookie changed; re-publish the verified prepared head")

func (s *Store) orgCodeGuardCookie(ctx context.Context) (int64, error) {
	if err := orgCodePagingJournal(ctx, s.q()); err != nil {
		return 0, err
	}
	for _, g := range orgCodeGuards() {
		var ok bool
		if e := s.q().QueryRowContext(ctx, "select exists(select 1 from sqlite_schema where type='trigger' and name=? and sql=?)", g.name, g.sql).Scan(&ok); e != nil {
			return 0, e
		}
		if !ok {
			return 0, errors.New("canonical organization file guards missing")
		}
	}
	return s.inboxCookie(ctx)
}

// EnableOrgCodePaging installs only these known guards in one source
// transaction. Existing inbox subscriptions must prove their original
// cookie/hooks. Move those cookies atomically across this exact DDL-only step.
func (s *Store) EnableOrgCodePaging(ctx context.Context) error {
	return s.withTxOnce(ctx, func(tx *Store) error {
		if _, e := tx.q().ExecContext(ctx, "update analytics_collection_state set value=value where 0"); e != nil {
			return e
		}
		if err := orgCodePagingJournal(ctx, tx.q()); err != nil {
			return err
		}
		var count int
		if e := tx.q().QueryRowContext(ctx, "select count(*) from sqlite_schema where type='trigger' and name glob ?", orgCodeGuardPrefix+"*").Scan(&count); e != nil {
			return e
		}
		if count > 0 {
			if _, e := tx.orgCodeGuardCookie(ctx); e != nil {
				return e
			}
			return tx.SetAnalyticsState(ctx, OrgCodePagingMode, "enabled")
		}
		var active bool
		if e := tx.q().QueryRowContext(ctx, `select exists(select 1 from code_snapshots where source_root in (?,?)) or exists(select 1 from analytics_collection_state where name glob ? or name glob ? or name=?)`, OrgCodeStageRoot, OrgCodeRetiredRoot, orgCodePageKey+"*", orgCodeSealPrefix+"*", orgCodeGate).Scan(&active); e != nil {
			return e
		}
		if active {
			return errors.New("file paging requires reconciliation of unguarded state")
		}
		prior, e := tx.inboxCookie(ctx)
		if e != nil {
			return e
		}
		pinned, e := tx.inboxPinnedOpen(ctx)
		if e != nil {
			return e
		}
		inputMode, e := tx.AnalyticsState(ctx, OrgInputProofMode)
		if e != nil {
			return e
		}
		if inputMode == "enabled" {
			stamp, err := tx.AnalyticsState(ctx, nativeInputCookieKey)
			if err != nil || stamp != fmt.Sprint(prior) {
				return errors.New("file paging requires a current input proof schema binding")
			}
			if err = tx.inputDependencyABI(ctx); err != nil {
				return err
			}
			var indexSQL string
			if err = tx.q().QueryRowContext(ctx, "select sql from sqlite_schema where type='index' and name=?", nativeInputIndexName).Scan(&indexSQL); err != nil || indexSQL != nativeInputIndexSQL {
				return errors.New("chronological input index differs before paging activation")
			}
		}
		for _, g := range orgCodeGuards() {
			if _, e = tx.q().ExecContext(ctx, g.sql); e != nil {
				return e
			}
		}
		next, e := tx.orgCodeGuardCookie(ctx)
		if e != nil {
			return e
		}
		if pinned {
			if _, e = tx.q().ExecContext(ctx, "update analytics_collection_state set value=json_set(value,'$.Cookie',?) where name glob 'native_embed_inbox_v1:p:*' and json_extract(value,'$.Cookie')=?", next, prior); e != nil {
				return e
			}
			if _, e = tx.inboxPinnedOpen(ctx); e != nil {
				return fmt.Errorf("subscription recheck after file guards: %w", e)
			}
		}
		if inputMode == "enabled" {
			if err := tx.inputDependencyABI(ctx); err != nil {
				return err
			}
			if err := tx.SetAnalyticsState(ctx, nativeInputCookieKey, fmt.Sprint(next)); err != nil {
				return err
			}
		}
		return tx.SetAnalyticsState(ctx, OrgCodePagingMode, "enabled")
	})
}
func (s *Store) beginOrgCodeWrite(ctx context.Context, repo int64) error {
	_, err := s.q().ExecContext(ctx, "insert into analytics_collection_state(name,value,updated_at) values(?,cast(? as text),strftime('%Y-%m-%dT%H:%M:%fZ','now'))", orgCodeGate, repo)
	return err
}
func (s *Store) endOrgCodeWrite(ctx context.Context, repo int64) error {
	result, e := s.q().ExecContext(ctx, "delete from analytics_collection_state where name=? and value=cast(? as text)", orgCodeGate, repo)
	if e != nil {
		return e
	}
	n, e := result.RowsAffected()
	if e != nil || n != 1 {
		return errors.New("file write scope lost")
	}
	return nil
}

type orgCodePageSeal struct {
	Receipt OrgCodeReceipt
	Cookie  int64
}

func (s *Store) withOrgCodePageTx(ctx context.Context, repo int64, fn func(*Store, int64) error) error {
	return s.withTxOnce(ctx, func(tx *Store) error {
		if e := tx.beginOrgCodeWrite(ctx, repo); e != nil {
			return e
		}
		cookie, e := tx.orgCodeGuardCookie(ctx)
		if e != nil {
			return e
		}
		if e = fn(tx, cookie); e != nil {
			return e
		}
		return tx.endOrgCodeWrite(ctx, repo)
	})
}
func VerifyOrgCodePageSeal(ctx context.Context, tx changeContractExec, r OrgCodeReceipt) (bool, error) {
	if r.Publication != "" && r.Publication != orgCodePagedPublication {
		return false, errors.New("unknown code manifest publication provenance")
	}
	var raw string
	e := tx.QueryRowContext(ctx, "select value from analytics_collection_state where name=?", fmt.Sprintf("%s%d", orgCodeSealPrefix, r.SnapshotID)).Scan(&raw)
	if errors.Is(e, sql.ErrNoRows) {
		if r.Publication == orgCodePagedPublication {
			return false, ErrOrgCodeFileSealStale
		}
		return false, nil
	}
	if e != nil {
		return false, e
	}
	var seal orgCodePageSeal
	if r.Publication != orgCodePagedPublication || orgCodeDecode(raw, &seal) != nil || seal.Receipt != r {
		return false, errors.New("mismatched paged code seal")
	}
	var cookie int64
	if e = tx.QueryRowContext(ctx, "pragma schema_version").Scan(&cookie); e != nil {
		return false, e
	}
	if cookie != seal.Cookie {
		return false, ErrOrgCodeFileSealStale
	}
	if e = orgCodePagingJournal(ctx, tx); e != nil {
		return false, e
	}
	for _, g := range orgCodeGuards() {
		var ok bool
		if e = tx.QueryRowContext(ctx, "select exists(select 1 from sqlite_schema where type='trigger' and name=? and sql=?)", g.name, g.sql).Scan(&ok); e != nil || !ok {
			return false, errors.New("unverified paged code integrity guards")
		}
	}
	return true, nil
}

func (s *Store) requireOrgCodePaging(ctx context.Context) error {
	mode, err := s.AnalyticsState(ctx, OrgCodePagingMode)
	if err != nil {
		return err
	}
	if mode != "enabled" {
		return errors.New("source file paging is paused")
	}
	return nil
}

func (s *Store) PauseOrgCodePaging(ctx context.Context) error {
	_, err := s.q().ExecContext(ctx, "update analytics_collection_state set value='paused' where name=? and value='enabled'", OrgCodePagingMode)
	return err
}

func (s *Store) withOptionalOrgCodeTx(ctx context.Context, repo int64, fn func(*Store) error) error {
	mode, e := s.AnalyticsState(ctx, OrgCodePagingMode)
	if e != nil {
		return e
	}
	if mode == "" {
		return s.withTxOnce(ctx, fn)
	}
	return s.withOrgCodePageTx(ctx, repo, func(tx *Store, _ int64) error { return fn(tx) })
}

// A source with these activated guards relies on v4 also for ordinary unpublishing.
// Portable/derived copies use their own detached strip path.
func requireUnpagedJournalTransition(ctx context.Context, q changeContractExec) error {
	present, err := changeContractTablePresent(ctx, q, "analytics_collection_state")
	if err != nil || !present {
		return err
	}
	var managed bool
	if err = q.QueryRowContext(ctx, "select exists(select 1 from analytics_collection_state where name=? or name glob ? or name glob ?)", OrgCodePagingMode, orgCodeSealPrefix+"*", orgCodePageKey+"*").Scan(&managed); err != nil {
		return err
	}
	if managed {
		return errors.New("native file publications require v4; preserve v4 for the filtered rollback")
	}
	return nil
}
