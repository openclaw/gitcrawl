package cli

import (
	"strings"
	"testing"
	"time"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestPrepareClusterBootstrapReservesExistingIDs(t *testing.T) {
	const groupKey = "fixture-candidate"
	sha := strings.Repeat("a", 64)
	options := clusterBootstrapOptions{binding: "binding", seedID: clusterBootstrapSeedPrefix + strings.Repeat("5", 16), planSHA: sha,
		maxBytes: 100000, capturedAt: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)}
	draft := &clusterGraphCandidate{Groups: []clusterCandidateGroup{{Key: groupKey, Representative: 11, Members: []clusterCandidateMember{{ThreadID: 11, Role: "canonical"}}}}}
	published := map[int64]store.NativeClusterContextThread{11: {ID: 11, Number: 42, Kind: "issue", State: "open", Title: "fixture", LabelsJSON: "[]"}}
	for _, mode := range []string{"new group", "exhausted IDs", "held", "bad reservation", "duplicate reservation", "unreserved target", "duplicate target", "missing group", "missing member"} {
		t.Run(mode, func(t *testing.T) {
			plan := clusterDraftReconciliation{Repository: "fixture/repo", GitHubRepositoryID: "1000",
				PlannerSHA256: sha, SnapshotID: "pg-gitcrawl-current-v1:fixture:29", Targets: []clusterDraftTarget{{CandidateKey: groupKey}},
				PreservedClusterIDs: []string{"9223372036854775806"}}
			threads := published
			switch mode {
			case "exhausted IDs":
				plan.PreservedClusterIDs[0] = "9223372036854775807"
			case "held":
				plan.Targets = nil
			case "bad reservation":
				plan.PreservedClusterIDs[0] = "-1"
			case "duplicate reservation":
				plan.PreservedClusterIDs = append(plan.PreservedClusterIDs, plan.PreservedClusterIDs[0])
			case "unreserved target":
				plan.Targets[0].ClusterID = 42
			case "duplicate target":
				plan.Targets[0].ClusterID = 9223372036854775806
				plan.Targets = append(plan.Targets, plan.Targets[0])
			case "missing group":
				plan.Targets[0].CandidateKey = "other"
			case "missing member":
				threads = nil
			}
			bundle, err := prepareClusterBootstrap(t.Context(), 1, "fixture", plan, draft, threads, options)
			if mode != "new group" {
				if err == nil || len(bundle.Manifest) != 0 {
					t.Fatalf("%s emitted an unqualified bootstrap bundle", mode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			seen := false
			for _, encoded := range bundle.Chunks {
				chunk, err := remote.DecodeGitHubSeedChunk(encoded)
				if err != nil {
					t.Fatal(err)
				}
				for _, row := range chunk.Changes {
					if row.Table != "groups" {
						continue
					}
					if row.Key[0].Value == nil || *row.Key[0].Value != "9223372036854775807" {
						t.Fatal("new group reused a reserved ID")
					}
					seen = true
				}
			}
			if !seen {
				t.Fatal("new group was missing from the bootstrap snapshot")
			}
			bound := len(bundle.Manifest) + len(bundle.Complete)
			for _, part := range bundle.Chunks {
				bound += len(part)
			}
			exact := options
			exact.maxBytes = int64(bound)
			if _, err := prepareClusterBootstrap(t.Context(), 1, "fixture", plan, draft, threads, exact); err != nil {
				t.Fatal("exact encoded byte bound was rejected", err)
			}
			exact.maxBytes--
			if partial, err := prepareClusterBootstrap(t.Context(), 1, "fixture", plan, draft, threads, exact); err == nil || len(partial.Manifest) != 0 {
				t.Fatal("one-byte-short encoding returned a bundle", err)
			}
		})
	}
}

func TestClusterBootstrapUsesOpaqueNodeIDs(t *testing.T) {
	for _, tc := range []struct {
		raw     any
		node    string
		wantErr bool
	}{{`{"node_id":"P_example"}`, "P_example", false}, {`{"node_id":null}`, "", false}, {nil, "", false},
		{`{"node_id":9007199254740993}`, "", true}, {`{"node_id":-1}`, "", true}, {`{"node_id":`, "", true}} {
		out := map[int64]store.NativeClusterContextThread{}
		err := readClusterBootstrapProjection(out, remote.QueryResult{Columns: []string{"body", "raw_json"}, Rows: [][]any{{nil, tc.raw}}}, []store.Thread{{ID: 1}})
		if (err != nil) != tc.wantErr {
			t.Fatalf("raw %v: err %v", tc.raw, err)
		}
		if err == nil {
			node := out[1].NodeID
			if (tc.node == "" && node != nil) || (tc.node != "" && (node == nil || *node != tc.node)) {
				t.Fatalf("raw %v: wrong node identity", tc.raw)
			}
		}
	}
}
