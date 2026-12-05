package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// These IDs belong to the private split archive lineage. Do not reuse them in a
// public archive with a different table-ID map.
var mirrorChangeTables = []changeContractTableSpec{
	{47, "thread_vectors", ChangeContractModeRows},
	{48, "documents", ChangeContractModeRows},
	{49, "thread_excluded_nodes", ChangeContractModeRows},
	{50, "analytics_collection_state", ChangeContractModeRows},
}

var readerStateKeyPrefixes = []string{"org_watch_public_v1:", OrgCodeManifestPrefix, OrgCodeUnbornPrefix}

var historyChangeTables = []changeContractTableSpec{
	{51, "comment_revisions", ChangeContractModeRows},
	{52, "pull_request_review_thread_revisions", ChangeContractModeRows},
	{53, "thread_code_snapshots", ChangeContractModeRows},
	{54, "thread_changed_files", ChangeContractModeRows},
	{55, "thread_hunk_signatures", ChangeContractModeRows},
}

func isMirrorContractVersion(version int64) bool {
	return version == ChangeContractVersionMirror || version == ChangeContractVersionHistory
}

func changeContractSpecsForVersion(version int64) []changeContractTableSpec {
	if !isMirrorContractVersion(version) {
		return changeContractTableSpecs
	}
	specs := make([]changeContractTableSpec, 0, len(changeContractTableSpecs)+len(mirrorChangeTables))
	for _, spec := range changeContractTableSpecs {
		if spec.name == "comments" || spec.name == "code_documents" {
			spec.mode = ChangeContractModeRows
		}
		if version == ChangeContractVersionHistory {
			switch spec.name {
			case "pull_request_files", "pull_request_commits", "pull_request_checks", "github_workflow_runs":
				spec.mode = ChangeContractModeRows
			}
		}
		specs = append(specs, spec)
	}
	specs = append(specs, mirrorChangeTables...)
	if version == ChangeContractVersionHistory {
		specs = append(specs, historyChangeTables...)
	}
	return specs
}

func requireParkedContractInbox(ctx context.Context, q changeContractExec) error {
	present, err := changeContractTablePresent(ctx, q, "analytics_collection_state")
	if err != nil || !present {
		return err
	}
	// Generation and schema-cookie changes invalidate active input subscriptions.
	// They must be parked through their ordinary owner before the transition.
	var enrolled bool
	if err := q.QueryRowContext(ctx, `select exists(select 1 from analytics_collection_state where name glob 'native_embed_inbox_v1:p:*')`).Scan(&enrolled); err != nil {
		return err
	}
	if enrolled {
		return fmt.Errorf("park active native embedding subscriptions before changing the mirror contract")
	}
	return nil
}

func disarmMirrorTables(ctx context.Context, q changeContractExec, from, to int64) error {
	// Retain the historical keys until normal pruning. Versions outside v3 do
	// not publish these table IDs; readers always start a new generation.
	var drop []changeContractTableSpec
	if from == ChangeContractVersionHistory {
		drop = append(drop, historyChangeTables...)
	}
	if to < ChangeContractVersionMirror {
		drop = append(drop, mirrorChangeTables...)
	}
	for _, spec := range drop {
		for _, event := range []string{"insert", "update", "delete"} {
			name := changeContractTriggerPrefix + spec.name + "_" + event
			if _, err := q.ExecContext(ctx, "drop trigger if exists "+sqliteQuotedIdentifier(name)); err != nil {
				return err
			}
		}
		if _, err := q.ExecContext(ctx, "delete from change_contract_tables where table_id = ? and table_name = ?", spec.id, spec.name); err != nil {
			return err
		}
	}
	return nil
}

// analytics_collection_state contains private scheduling and model-queue keys.
// Only publish names of reader-visible scope and file-manifest records; handle
// moves across that boundary without journaling the unrelated name or value.
func changeContractReaderStateTriggers(spec changeContractTableSpec, changed string) []changeContractTrigger {
	visible := func(ref string) string {
		match := make([]string, len(readerStateKeyPrefixes))
		for i, prefix := range readerStateKeyPrefixes {
			match[i] = ref + ".name glob '" + prefix + "*'"
		}
		return "(" + strings.Join(match, " or ") + ")"
	}
	oldVisible, newVisible := visible("OLD"), visible("NEW")
	leaves := oldVisible + " and OLD.name is not NEW.name"
	triggers := changeContractTriggers(spec, []string{"name"})
	guard := func(sql, predicate string) string {
		return strings.Replace(sql, "\nbegin\n", "\nwhen "+predicate+"\nbegin\n", 1)
	}
	triggers[0].sql = guard(triggers[0].sql, newVisible)
	triggers[2].sql = guard(triggers[2].sql, oldVisible)
	// A key can move between two admitted names (two events), into or out of
	// scope (one event), or remain unchanged in name with a new value (update).
	triggers[1].sql = fmt.Sprintf(`create trigger %s
after update on "analytics_collection_state"
when (%s or %s) and (%s)
begin
	update change_contract_sequence set value = value + 1 where id = 1 and %s;
	insert into change_contract_log(seq, table_id, op, row_key)
		select value, %d, %d, OLD.name from change_contract_sequence where id = 1 and %s;
	update change_contract_sequence set value = value + 1 where id = 1 and %s;
	insert into change_contract_log(seq, table_id, op, row_key)
		select value, %d, case when OLD.name is NEW.name then %d else %d end, NEW.name
		from change_contract_sequence where id = 1 and %s;
	update change_contract_tables set last_seq = (select value from change_contract_sequence where id = 1) where table_id = %d;
end`, sqliteQuotedIdentifier(triggers[1].name), oldVisible, newVisible, changed, leaves,
		spec.id, ChangeContractOpDelete, leaves, newVisible, spec.id, ChangeContractOpUpdate, ChangeContractOpInsert, newVisible, spec.id)
	return triggers
}

// A predecessor can leave self-consistent registered metadata and physical
// triggers that implement an older coverage floor. Attest all three events
// against this version before advertising a table or family as armed.
func mirrorContractTableCurrent(ctx context.Context, q changeContractExec, spec changeContractTableSpec) (bool, error) {
	keys, err := changeContractKeyColumns(ctx, q, spec.name)
	if err != nil {
		return false, err
	}
	triggers, err := changeContractExpectedTriggers(ctx, q, spec, keys, ChangeContractVersionMirror)
	if err != nil {
		return false, err
	}
	keyJSON, err := json.Marshal(keys)
	if err != nil {
		return false, err
	}
	var exact bool
	err = q.QueryRowContext(ctx, `select exists(select 1 from change_contract_tables where
        table_id=? and table_name=? and mode=? and key_columns=? and
        insert_trigger=? and update_trigger=? and delete_trigger=?)`, spec.id, spec.name, spec.mode, string(keyJSON),
		sqliteStoredCreateSQL(triggers[0].sql), sqliteStoredCreateSQL(triggers[1].sql), sqliteStoredCreateSQL(triggers[2].sql)).Scan(&exact)
	return exact, err
}

// Both public and split archives are SQLite schema 16. Verify the source
// layout even on first enable and reject registered IDs from another lineage
// before modifying any journal or triggers.
func checkMirrorContractLineage(ctx context.Context, q changeContractExec, current int64, downgrading bool) error {
	var split bool
	if err := q.QueryRowContext(ctx, `select count(*)=5 from sqlite_schema where
        (type='table' and name in ('record_efficiency_state','thread_checks','pull_request_detail_fetches','record_check_observations')) or
        (type='view' and name='threads_current')`).Scan(&split); err != nil {
		return err
	}
	if split {
		if err := q.QueryRowContext(ctx, `select exists(select 1 from record_efficiency_state where id=1 and version=?)`, RecordEfficiencyVersion).Scan(&split); err != nil {
			return err
		}
	}
	if !split {
		if !downgrading {
			return fmt.Errorf("mirror contract requires the enrolled private record-efficient archive lineage")
		}
		// A predecessor may have removed the layout marker. Only a positively
		// identified historic native v3 map permits an explicit downward transition.
		var pinned int
		if err := q.QueryRowContext(ctx, `select count(*) from change_contract_tables where table_id in (38,39,45,46,47,48,49,50)`).Scan(&pinned); err != nil {
			return err
		}
		if pinned != 8 {
			return fmt.Errorf("cannot identify previous private v3 mapping for downgrade")
		}
	}
	present, err := changeContractTablePresent(ctx, q, "change_contract_tables")
	if err != nil || !present {
		return err
	}
	expected := make(map[int64]string)
	for _, spec := range changeContractSpecsForVersion(max(current, int64(ChangeContractVersionMirror))) {
		expected[spec.id] = spec.name
	}
	rows, err := q.QueryContext(ctx, "select table_id, table_name from change_contract_tables")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			return err
		}
		if expected[id] != name || name == "" {
			return fmt.Errorf("incompatible native change-contract ID %d", id)
		}
	}
	return rows.Err()
}
