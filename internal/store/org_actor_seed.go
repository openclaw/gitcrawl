package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
)

const orgWatchActorSeedKey = "org_watch_actor_seed_v1"

// Through belongs to this exact source journal and schema. QueueHash covers
// the requested actor queues at or below QueueRowID, allowing new capture to add
// rows while detecting a deleted or replaced historical obligation.
type orgWatchActorSeed struct {
	Identities                              bool
	Epoch                                   string
	Generation, Cookie, Through, QueueRowID int64
	QueueHash                               string
}

func (s *Store) actorQueueHash(ctx context.Context, high int64, identities bool) (string, error) {
	rows, err := s.q().QueryContext(ctx, `select kind,node_id from analytics_pending_nodes
		where (kind='profile' or (? and kind='identity')) and rowid<=? order by kind,node_id`, identities, high)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	h := sha256.New()

	var size [binary.MaxVarintLen64]byte
	for rows.Next() {
		var kind, id string
		if err = rows.Scan(&kind, &id); err != nil {
			return "", err
		}
		for _, part := range []string{kind, id} {
			n := binary.PutUvarint(size[:], uint64(len(part)))
			h.Write(size[:n])
			io.WriteString(h, part)
		}
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *Store) actorSeedJournalReady(ctx context.Context) (bool, error) {
	version, present := changeContractStoredVersionIfPresent(ctx, s.q())
	if !present || version != ChangeContractVersionHistory {
		return false, nil
	}
	for _, spec := range changeContractSpecsForVersion(version) {
		switch spec.name {
		case "threads", "comments", "thread_excluded_nodes":
			current, err := mirrorContractTableCurrent(ctx, s.q(), spec)
			if err != nil || !current {
				return false, err
			}
			armed, err := changeContractTableArmed(ctx, s.q(), spec.name)
			if err != nil || !armed {
				return false, err
			}
		}
	}
	return true, nil
}

func (s *Store) seedAllWatchActors(ctx context.Context, identities bool) error {
	if err := s.SeedAnalyticsNodes(ctx, true); err != nil {
		return err
	}
	if identities {
		return s.SeedAnalyticsNodes(ctx, false)
	}
	return nil
}

func (s *Store) SeedOrgWatchActors(ctx context.Context, identities bool) (string, error) {
	mode := "full"
	err := s.WithTx(ctx, func(tx *Store) error {
		mode = "full"
		ready, err := tx.actorSeedJournalReady(ctx)
		if err != nil {
			return err
		}
		if !ready {
			if err = tx.seedAllWatchActors(ctx, identities); err != nil {
				return err
			}
			return tx.SetAnalyticsState(ctx, orgWatchActorSeedKey, "")
		}
		var current, prior orgWatchActorSeed
		current.Identities = identities
		var pruned, excludeSeq int64
		err = tx.q().QueryRowContext(ctx, `select epoch,generation,value,pruned_through,
			(select last_seq from change_contract_tables where table_name='thread_excluded_nodes')
			from change_contract_state join change_contract_sequence using(id) where id=1`).Scan(&current.Epoch, &current.Generation, &current.Through, &pruned, &excludeSeq)
		if err != nil {
			return err
		}
		current.Cookie, err = tx.inboxCookie(ctx)
		if err != nil {
			return err
		}
		raw, err := tx.AnalyticsState(ctx, orgWatchActorSeedKey)
		if err != nil {
			return err
		}
		valid := json.Unmarshal([]byte(raw), &prior) == nil && prior.Identities == identities && prior.Epoch == current.Epoch && prior.Generation == current.Generation && prior.Cookie == current.Cookie && prior.Through >= pruned && prior.Through <= current.Through && prior.Through >= excludeSeq && prior.QueueRowID >= 0 && len(prior.QueueHash) == 64
		if valid {
			var recorded int64
			if err = tx.q().QueryRowContext(ctx, `select count(*) from change_contract_log where seq>? and seq<=?`, prior.Through, current.Through).Scan(&recorded); err != nil {
				return err
			}
			valid = recorded == current.Through-prior.Through
		}
		if valid {
			actual, err := tx.actorQueueHash(ctx, prior.QueueRowID, identities)
			if err != nil {
				return err
			}
			valid = actual == prior.QueueHash
		}
		if valid {
			mode = "journal"
			if err = tx.seedChangedActors(ctx, prior.Through, current.Through, identities); err != nil {
				return err
			}
		} else if err = tx.seedAllWatchActors(ctx, identities); err != nil {
			return err
		}
		if err = tx.q().QueryRowContext(ctx, "select coalesce(max(rowid),0) from analytics_pending_nodes").Scan(&current.QueueRowID); err != nil {
			return err
		}
		current.QueueHash, err = tx.actorQueueHash(ctx, current.QueueRowID, identities)
		if err != nil {
			return err
		}
		data, err := json.Marshal(current)
		if err != nil {
			return err
		}
		return tx.SetAnalyticsState(ctx, orgWatchActorSeedKey, string(data))
	})
	return mode, err
}

func (s *Store) seedChangedActors(ctx context.Context, after, through int64, identities bool) error {
	// Materialize the changed primary keys before reading raw source JSON.
	// Actor identity repairs are native inputs outside the row journal and
	// always contribute their current full set, including direct older repairs.
	_, err := s.q().ExecContext(ctx, `with changed(table_id,row_key) as materialized(
		select distinct table_id,row_key from change_contract_log where seq>? and seq<=?
		and table_id in (2,15) and op<>3
	), raw_rows(raw_json) as (
		select t.raw_json from changed c cross join threads t on t.id=c.row_key where c.table_id=2
		union all select t.raw_json from changed c cross join comments t on t.id=c.row_key where c.table_id=15
	), nodes(parent,actor) as (
		select json_extract(raw_json,'$.node_id'),json_extract(raw_json,'$.user.node_id')
		from raw_rows where json_valid(raw_json)
	), needed(node_id,kind) as (
		select coalesce(actor,parent),case when actor is null then 'identity' else 'profile' end
		from nodes where actor is not null or (? and parent is not null)
		union select actor_node_id,'profile' from actor_identity_evidence where actor_node_id is not null
	)
	insert or ignore into analytics_pending_nodes(node_id,kind)
	select node_id,kind from needed`, after, through, identities)
	return err
}
