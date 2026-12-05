package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

var mirrorChangeTables = []changeContractTableSpec{
	{40, "documents", ChangeContractModeRows},
	{41, "thread_vectors", ChangeContractModeRows},
	{42, "analytics_collection_state", ChangeContractModeRows},
}

// The public-org grant is a replacement set. Other analytics state is private.
var readerChangeKeyPrefixes = []string{"org_watch_public_v1:"}

func recordedChangeContractVersion(ctx context.Context, q changeContractExec) (int64, error) {
	var version int64
	err := q.QueryRowContext(ctx, "select contract_version from change_contract_state where id=1").Scan(&version)
	if err == nil && version != ChangeContractVersion && version != ChangeContractMirrorVersion {
		err = fmt.Errorf("unsupported recorded change contract version %d", version)
	}
	return version, err
}
func changeContractSpecsForVersion(version int64) []changeContractTableSpec {
	if version != ChangeContractMirrorVersion {
		return changeContractTableSpecs
	}
	specs := make([]changeContractTableSpec, 0, len(changeContractTableSpecs)+len(mirrorChangeTables))
	for _, spec := range changeContractTableSpecs {
		if spec.name == "code_documents" {
			spec.mode = ChangeContractModeRows
		}
		specs = append(specs, spec)
	}
	return append(specs, mirrorChangeTables...)
}

func disarmChangeContractMirrorTables(ctx context.Context, q changeContractExec) error {
	// Retain the historical keys until normal pruning. Earlier versions do
	// not publish these table IDs; readers always start a new generation.
	for _, spec := range mirrorChangeTables {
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

// Most analytics state is internal. Journal only public organization grants and handle
// moves across that boundary without journaling the unrelated name or value.
func changeContractReaderStateTriggers(spec changeContractTableSpec, changed string) []changeContractTrigger {
	visible := func(ref string) string {
		match := make([]string, len(readerChangeKeyPrefixes))
		for i, prefix := range readerChangeKeyPrefixes {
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
func contractTableMatchesVersion(ctx context.Context, q changeContractExec, spec changeContractTableSpec, version int64) (bool, error) {
	keys, err := changeContractKeyColumns(ctx, q, spec.name)
	if err != nil {
		return false, err
	}
	triggers, err := expectedChangeContractTriggers(ctx, q, spec, keys, version)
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

func checkChangeContractTableIDs(ctx context.Context, q changeContractExec) error {
	present, err := changeContractTablePresent(ctx, q, "change_contract_tables")
	if err != nil || !present {
		return err
	}
	expected := map[int64]string{}
	for _, spec := range changeContractSpecsForVersion(ChangeContractMirrorVersion) {
		expected[spec.id] = spec.name
	}
	rows, err := q.QueryContext(ctx, "select table_id,table_name from change_contract_tables")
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
			return fmt.Errorf("unexpected change-contract table ID %d", id)
		}
	}
	return rows.Err()
}

func expectedChangeContractTriggers(ctx context.Context, q changeContractExec, spec changeContractTableSpec, keys []string, version int64) ([]changeContractTrigger, error) {
	triggers := changeContractTriggers(spec, keys)
	if version != ChangeContractMirrorVersion {
		return triggers, nil
	}
	rows, err := q.QueryContext(ctx, "select name from pragma_table_info(?) order by cid", spec.name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		col := sqliteQuotedIdentifier(name)
		parts = append(parts, "OLD."+col+" is not NEW."+col)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		parts = append(parts, "OLD.rowid is not NEW.rowid")
	}
	changed := strings.Join(parts, " or ")
	if spec.name == "analytics_collection_state" {
		return changeContractReaderStateTriggers(spec, changed), nil
	}
	triggers[1].sql = strings.Replace(triggers[1].sql, "\nbegin\n", "\nwhen "+changed+"\nbegin\n", 1)
	return triggers, nil
}

func sqliteStoredCreateSQL(sql string) string {
	return strings.Replace(sql, "create trigger ", "CREATE TRIGGER ", 1)
}
