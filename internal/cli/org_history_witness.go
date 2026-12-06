package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type orgPayloadWitnessKey struct{}
type orgPayloadWitnesses struct {
	members map[int]store.OrgHistoryWitness
}

// Retain the identity of the exact fetched and applied conversation. Hash the
// source projection including its complete accepted child lists and PR metadata.
// No raw provider body is copied into the scheduling store.
func (w *orgPayloadWitnesses) record(r gh.OrgRepository, lane int, numbers []int, batch gh.HistoryBatch, begin, end time.Time) error {
	if len(numbers) != len(batch.Items) || lane < 0 || lane > 1 {
		return errors.New("invalid native history witness batch")
	}
	w.members = make(map[int]store.OrgHistoryWitness, len(numbers))
	if begin.IsZero() || end.IsZero() || end.UTC().Before(begin.UTC()) {
		return nil
	}
	kind := []string{"issue", "pull_request"}[lane]
	for i, item := range batch.Items {
		node, _ := item.Thread["node_id"].(string)
		created, _ := item.Thread["created_at"].(string)
		born, e := time.Parse(time.RFC3339Nano, created)
		if node == "" || e != nil {
			continue
		}
		created = born.UTC().Format(time.RFC3339Nano)
		h := sha256.New()
		if e := json.NewEncoder(h).Encode(item); e != nil {
			return e
		}
		w.members[numbers[i]] = store.OrgHistoryWitness{RepositoryID: r.ID, RepositoryNode: r.NodeID, Repository: r.FullName, Number: numbers[i], Kind: kind, Node: node, Created: created, PayloadSHA256: hex.EncodeToString(h.Sum(nil)), FetchBegan: begin.UTC().Format(time.RFC3339Nano), AppliedAt: end.UTC().Format(time.RFC3339Nano)}
	}
	return nil
}
