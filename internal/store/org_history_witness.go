package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// A witness records one acquisition of this parent and its conversation.
// It describes the observed version. A later provider edit is separate work.
type OrgHistoryWitness struct {
	RepositoryID                                                          int64
	RepositoryNode, Repository                                            string
	Number                                                                int
	Kind, Node, Created, PayloadSHA256, FetchBegan, AppliedAt, Generation string
	LocalThreadID                                                         int64
}

func (w OrgHistoryWitness) key() string {
	return fmt.Sprintf("org_history_payload_witness_v1:%d:%s:%d", w.RepositoryID, w.Kind, w.Number)
}

// Query through the transaction used to acknowledge the selected parents. The
// normal owner purge protects against reuse of the maximum local row ID. A
// stored witness may only match its own local row and provider node.
func (s *Store) OrgWitnessThreadID(ctx context.Context, w OrgHistoryWitness) (int64, error) {
	var id int64
	err := s.q().QueryRowContext(ctx, `select t.id from repositories r join threads t on t.repo_id=r.id where r.full_name=? and r.github_repo_id=? and json_extract(r.raw_json,'$.node_id')=? and t.number=? and t.kind=? and (?=0 or t.id=?) and json_extract(t.raw_json,'$.node_id')=? and not exists(select 1 from thread_exclusions e where e.repository=lower(r.full_name) and e.number=t.number)`, w.Repository, strconv.FormatInt(w.RepositoryID, 10), w.RepositoryNode, w.Number, w.Kind, w.LocalThreadID, w.LocalThreadID, w.Node).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return id, err
}
func (s *Store) StoreOrgHistoryWitness(ctx context.Context, w OrgHistoryWitness, generation string) error {
	id, err := s.OrgWitnessThreadID(ctx, w)
	if err != nil {
		return err
	}
	// An excluded selection, older local representation, or racing withdrawal
	// can never earn reusable witness credit.
	if id == 0 {
		return nil
	}
	w.Generation = generation
	w.LocalThreadID = id
	b, e := json.Marshal(w)
	if e != nil {
		return e
	}
	return s.SetAnalyticsState(ctx, w.key(), string(b))
}
