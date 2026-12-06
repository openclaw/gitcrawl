package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

type QualifiedClusterPublication struct {
	SourceClock                          *LocalClusterSourceClock
	RepoID                               int64
	InputSHA256, Algorithm, Model, Basis string
	Dimensions                           int
	RetireMissing                        bool
	Availability                         ClusterAvailability
}

// Both the native cluster controller and the regular enrolled CLI use this
// transaction to publish only reconciled identities and atomically select their
// full immutable candidate generation.
func (tx *Store) ApplyQualifiedClusterPublication(ctx context.Context, binding QualifiedClusterPublication, inputs []DurableClusterInput, plan ClusterQuarantinePlan, proofHash string) (SaveDurableClustersResult, error) {
	var result SaveDurableClustersResult
	if tx.queries == nil {
		return result, errors.New("qualified cluster publication requires a transaction")
	}
	if binding.Model == "" {
		owner, e := tx.AnalyticsState(ctx, fmt.Sprintf("org_cluster_publisher_v1:%d", binding.RepoID))
		if e != nil {
			return result, e
		}
		if owner != "" {
			return result, errors.New("regular enrolled model owns the native cluster selection")
		}
	}
	if binding.RepoID != plan.RepositoryID || binding.InputSHA256 != plan.InputSHA256 {
		return result, errors.New("qualified cluster plan owner or input changed")
	}
	_, actual, e := plan.Proof()
	if e != nil || actual != proofHash {
		return result, errors.New("qualified cluster proof changed")
	}
	e = func() error {
		var e error
		if len(plan.SelectedIDs) == 0 {
			return fmt.Errorf("no_publishable_input")
		}
		// Exact target pinning preserves the existing ID even if automatic
		// representative selection changes its candidate-derived key.
		publish := append([]DurableClusterInput(nil), plan.Published...)
		for i := range publish {
			target := plan.Targets[i]
			if target.CandidateKey != publish[i].StableKey {
				return fmt.Errorf("publication target ordering mismatch")
			}
			if target.ClusterID != 0 {
				resolved, e := tx.reconcilePartialDurableClusterInput(ctx, binding.RepoID, publish[i])
				if e != nil {
					return e
				}
				var actual int64
				if e = tx.q().QueryRowContext(ctx, "select id from cluster_groups where repo_id=? and stable_key=?", binding.RepoID, resolved.StableKey).Scan(&actual); e != nil {
					return e
				}
				if actual != target.ClusterID {
					return fmt.Errorf("resolved publication identity changed")
				}
				publish[i].StableKey = resolved.StableKey
				publish[i].StableSlug = resolved.StableSlug
				publish[i].Title = resolved.Title
			}
		}
		scope := plan.Scope(binding.Availability.Scope, 0, proofHash)
		if len(publish) == 0 {
			result.RunID, e = tx.insertClusterRun(ctx, binding.RepoID, time.Now().UTC().Format(time.RFC3339Nano))
			if e == nil {
				_, e = tx.q().ExecContext(ctx, "update cluster_runs set status='blocked_identity',stats_json='{}' where id=?", result.RunID)
			}
		} else if scope.Mode == "full-native" && binding.RetireMissing {
			result, e = tx.SaveCompleteScopedClusters(ctx, binding.RepoID, publish, plan.PreservedGroupIDs...)
		} else {
			result, e = tx.SaveAvailableSubsetClusters(ctx, binding.RepoID, publish)
		}
		if e != nil {
			return e
		}
		after, e := tx.ClusterQuarantineRowHash(ctx, binding.RepoID, plan.PreservedGroupIDs)
		if e != nil {
			return e
		}
		if after != plan.ProtectedPreimageSHA256 {
			return fmt.Errorf("quarantined identity postimage changed; rollback")
		}
		scope.RunID = strconv.FormatInt(result.RunID, 10)
		if scope.Mode == "full-native" {
			scope.LastFullRunID = &scope.RunID
		} else {
			rows, e := tx.q().QueryContext(ctx, "select id,stats_json from cluster_runs where repo_id=? and id<? and scope='durable' and status in ('success','completed') order by id desc", binding.RepoID, result.RunID)
			if e != nil {
				return e
			}
			for rows.Next() {
				var id int64
				var raw *string
				if e = rows.Scan(&id, &raw); e != nil {
					rows.Close()
					return e
				}
				if raw != nil {
					p, e := decodeClusterScope([]byte(*raw), id, scope.Repository)
					if e != nil {
						rows.Close()
						return e
					}
					if p != nil && p.Mode == "full-native" {
						scope.LastFullRunID = clusterRunKey(id)
						break
					}
				}
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return e
			}
		}
		if e = tx.q().QueryRowContext(ctx, "select coalesce(sum(cm.last_seen_run_id=?),0),coalesce(sum(cm.last_seen_run_id IS NOT ?),0) from cluster_memberships cm join cluster_groups cg on cg.id=cm.cluster_id where cg.repo_id=? and cg.status='active' and cm.state='active'", result.RunID, result.RunID, binding.RepoID).Scan(&scope.RefreshedMemberships, &scope.RetainedPriorMemberships); e != nil {
			return e
		}
		if e = ValidateClusterScope(scope, result.RunID, scope.Repository); e != nil {
			return e
		}
		// Record the complete computed partition as this run's immutable v3
		// generation and select it in the same transaction. It never writes the
		// durable identity tables, so the quarantine postimage stays unchanged.
		// Resolve every published target to the durable ID actually written in
		// this run, including identities this publication just created.
		publishedIDs := map[string]int64{}
		for i, target := range plan.Targets {
			var id int64
			if e = tx.q().QueryRowContext(ctx, "select id from cluster_groups where repo_id=? and stable_key=?", binding.RepoID, publish[i].StableKey).Scan(&id); e != nil {
				return fmt.Errorf("resolve published durable identity: %w", e)
			}
			publishedIDs[target.CandidateKey] = id
		}
		if _, e = tx.SaveClusterCandidateGeneration(ctx, ClusterCandidateGenerationInput{RepoID: binding.RepoID, RunID: result.RunID,
			Algorithm: binding.Algorithm, InputSHA256: binding.InputSHA256, QuarantinePlanSHA256: proofHash, Plan: plan,
			PublishedClusterIDs: publishedIDs}); e != nil {
			return e
		}
		if after, e = tx.ClusterQuarantineRowHash(ctx, binding.RepoID, plan.PreservedGroupIDs); e != nil {
			return e
		}
		if after != plan.ProtectedPreimageSHA256 {
			return fmt.Errorf("computed candidate generation changed quarantined identities; rollback")
		}
		admissionAt := binding.Availability.AdmissionAt
		if binding.SourceClock != nil {
			admissionAt = binding.SourceClock.RevalidatedAt
		}
		if _, e = tx.q().ExecContext(ctx, "update cluster_runs set started_at=?,finished_at=? where id=?", admissionAt, time.Now().UTC().Format(time.RFC3339Nano), result.RunID); e != nil {
			return e
		}

		// Persist the no-op proof with the cluster transaction. The state hash omits
		// only this self-referential receipt key, so a lost host receipt cannot cause
		// another identical graph run after crash recovery.
		var statsRaw string
		if e = tx.q().QueryRowContext(ctx, "select stats_json from cluster_runs where id=?", result.RunID).Scan(&statsRaw); e != nil {
			return e
		}
		var stats map[string]any
		if e = json.Unmarshal([]byte(statsRaw), &stats); e != nil {
			return e
		}
		stats["native_producer"] = map[string]any{"input_sha256": binding.InputSHA256, "state_sha256": "", "algorithm": binding.Algorithm, "scope": scope, "availability_evidence": binding.Availability.Unavailable, "quarantine_plan_sha256": proofHash}
		if binding.Model != "" {
			producer := stats["native_producer"].(map[string]any)
			producer["model"] = binding.Model
			producer["basis"] = binding.Basis
			producer["dimensions"] = binding.Dimensions
			producer["computed_clusters"] = len(inputs)
			producer["computed_members"] = len(plan.SelectedIDs)
			if binding.SourceClock != nil {
				producer["source_snapshot"] = binding.SourceClock
			}
		}
		encoded, e := json.Marshal(stats)
		if e != nil {
			return e
		}
		if _, e = tx.q().ExecContext(ctx, "update cluster_runs set stats_json=? where id=?", string(encoded), result.RunID); e != nil {
			return e
		}
		return nil
	}()
	return result, e
}
