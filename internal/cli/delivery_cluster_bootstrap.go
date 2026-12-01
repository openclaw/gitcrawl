package cli

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/remotedelivery"
	"github.com/openclaw/gitcrawl/internal/store"
)

const clusterBootstrapScope = remotedelivery.ClusterBootstrapScope
const clusterBootstrapSeedPrefix = remotedelivery.ClusterBootstrapSeedPrefix

type clusterBootstrapOptions struct {
	binding, seedID, planSHA, captured string
	maxBytes                           int64
	capturedAt                         time.Time
}

func clusterBootstrapFlags(fs *flag.FlagSet) *clusterBootstrapOptions {
	o := new(clusterBootstrapOptions)
	fs.StringVar(&o.binding, "binding", "", "registered cluster binding ID")
	fs.StringVar(&o.seedID, "seed-id", "", "fixed 32-character lowercase hex seed identity")
	fs.StringVar(&o.planSHA, "plan-sha256", "", "expected reviewed quarantine plan digest")
	fs.StringVar(&o.captured, "captured-at", "", "fixed nonfuture RFC3339Nano timestamp")
	fs.Int64Var(&o.maxBytes, "max-encoded-bytes", 0, "positive total seed request byte bound")
	return o
}

func (o *clusterBootstrapOptions) validate() error {
	validHex := func(input string, size int) bool {
		raw, err := hex.DecodeString(input)
		return err == nil && len(raw) == size && hex.EncodeToString(raw) == input
	}
	var err error
	o.capturedAt, err = time.Parse(time.RFC3339Nano, o.captured)
	if o.binding == "" || !validHex(o.seedID, 16) || !strings.HasPrefix(o.seedID, clusterBootstrapSeedPrefix) || !validHex(o.planSHA, 32) || err != nil || o.capturedAt.IsZero() || o.capturedAt.After(time.Now()) ||
		o.maxBytes <= 0 || o.maxBytes > int64(remote.MaxChangeBytes)*int64(remote.MaxSeedChunks+2) {
		return errors.New("prepare-cluster-bootstrap requires binding, seed ID beginning 7067626f6f747631, reviewed plan digest, nonfuture capture time and positive encoded byte bound")
	}
	return nil
}

func readClusterBootstrapProjection(out map[int64]store.NativeClusterContextThread, page remote.QueryResult, threads []store.Thread) error {
	cells, err := clusterInputCells(page, "body", "raw_json")
	if err != nil {
		return err
	}
	for i, row := range threads {
		thread := store.NativeClusterContextThread{ID: row.ID, Number: int64(row.Number), Kind: row.Kind, State: row.State, Title: row.Title, LabelsJSON: row.LabelsJSON}
		if row.UpdatedAtGitHub != "" {
			thread.UpdatedAt = &row.UpdatedAtGitHub
		}
		if cells[i][0] != nil {
			body, ok := cells[i][0].(string)
			if !ok {
				return errClusterInputRows
			}
			var runes int
			for j := range body {
				if runes == 800 {
					body = body[:j]
					break
				}
				runes++
			}
			thread.Body = &body
		}
		if cells[i][1] != nil {
			raw, ok := cells[i][1].(string)
			var identity struct {
				NodeID *string `json:"node_id"`
			}
			if !ok || json.Unmarshal([]byte(raw), &identity) != nil {
				return errClusterInputRows
			}
			thread.NodeID = identity.NodeID
		}
		out[row.ID] = thread
	}
	return nil
}

func prepareClusterBootstrap(ctx context.Context, repoID int64, archive string, plan clusterDraftReconciliation, draft *clusterGraphCandidate, threads map[int64]store.NativeClusterContextThread, o clusterBootstrapOptions) (remotedelivery.ClusterBundle, error) {
	if plan.PlannerSHA256 != o.planSHA {
		return remotedelivery.ClusterBundle{}, errors.New("reconciled cluster plan differs from the reviewed digest")
	}
	if len(plan.Targets) == 0 {
		return remotedelivery.ClusterBundle{}, errors.New("cluster draft has no unconflicted groups for bootstrap")
	}
	ctxRows := store.NativeClusterContext{Profile: store.NativeClusterContextProfile, View: store.NativeClusterContextView, RepositoryID: repoID,
		Repository: strings.ToLower(plan.Repository), GitHubRepositoryID: plan.GitHubRepositoryID, SHA256: plan.PlannerSHA256,
		Selection: store.NativeClusterContextSelection{Source: "durable_cluster", ScopeStatus: clusterBootstrapScope,
			Scope: &store.NativeClusterContextScope{Mode: clusterBootstrapScope, PolicyDigest: store.ClusterQuarantinePolicyDigest, SourceThrough: plan.SnapshotID}}}
	var maxID int64
	reserved := make(map[int64]bool, len(plan.PreservedClusterIDs))
	for _, id := range plan.PreservedClusterIDs {
		n, err := strconv.ParseInt(id, 10, 64)
		if err != nil || n <= 0 || reserved[n] {
			return remotedelivery.ClusterBundle{}, errors.New("invalid reserved cluster identity")
		}
		maxID = max(maxID, n)
		reserved[n] = true
	}
	groups := make(map[string]clusterCandidateGroup, len(draft.Groups))
	for _, group := range draft.Groups {
		groups[group.Key] = group
	}
	assigned := make(map[int64]bool, len(plan.Targets))
	for _, target := range plan.Targets {
		id := target.ClusterID
		if id == 0 {
			if maxID == math.MaxInt64 {
				return remotedelivery.ClusterBundle{}, errors.New("cluster identity range is exhausted")
			}
			maxID++
			id = maxID
		} else if !reserved[id] || assigned[id] {
			return remotedelivery.ClusterBundle{}, errors.New("cluster target identity conflicts with the retained reservations")
		}
		assigned[id] = true
		group, ok := groups[target.CandidateKey]
		if !ok {
			return remotedelivery.ClusterBundle{}, errClusterInputRows
		}
		ctxRows.Groups = append(ctxRows.Groups, store.NativeClusterContextGroup{ID: id, Status: "active", RepresentativeThreadID: &group.Representative, MemberCount: int64(len(group.Members))})
		for _, member := range group.Members {
			thread, ok := threads[member.ThreadID]
			if !ok {
				return remotedelivery.ClusterBundle{}, errClusterInputRows
			}
			ctxRows.Members = append(ctxRows.Members, store.NativeClusterContextMember{GroupID: id, ThreadID: member.ThreadID, State: "active", Role: member.Role, Generation: "seen_in_run"})
			ctxRows.Threads = append(ctxRows.Threads, thread)
		}
	}
	ctxRows.Rows = 1 + int64(len(ctxRows.Groups)+len(ctxRows.Members)+len(ctxRows.Threads))
	report, err := remotedelivery.ProjectClusterContext(ctx, ctxRows, o.capturedAt)
	if err != nil {
		return remotedelivery.ClusterBundle{}, clusterExportError(err)
	}
	seed, err := remotedelivery.PrepareClusterSeed(ctx, report, remotedelivery.PrivateSeedRequest{Archive: archive, BindingID: o.binding, SeedID: o.seedID, MaxBytes: o.maxBytes})
	if err != nil {
		return remotedelivery.ClusterBundle{}, clusterExportError(err)
	}
	return remotedelivery.ClusterBundle{Profile: report.Profile, Manifest: seed.Manifest, Chunks: seed.Chunks, Complete: seed.Complete}, nil
}
