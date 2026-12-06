package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"strings"

	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
)

type EnrolledClusterAdmission struct {
	CapturedAt                                                            string
	RepoID                                                                int64
	Repository, Model, Basis, Algorithm, InputSHA256, SourceSHA256, Epoch string
	CapturePhysical, CapturePolicy                                        string
	Dimensions                                                            int
	SourceScope                                                           ClusterAvailability
	Selected                                                              []int64
}

// The graph input is private to one local command. It is never serialized.
type EnrolledClusterGraph struct {
	Vectors []ThreadVector
	Threads map[int64]Thread
	Packed  map[int64]string
}
type EnrolledClusterRefresh func(EnrolledClusterAdmission, *EnrolledClusterGraph) ([]DurableClusterInput, error)

type EnrolledClusterPublished struct {
	SaveDurableClustersResult
	GenerationID, SelectedGenerationID int64
	ComputedClusters, ComputedMembers  int
	Scope                              ClusterScope
}

// A prior native publisher owns these identities. A regular computed graph must
// continue that reader's selected-generation and quarantine contract.
func (s *Store) EnrolledClusterOwner(ctx context.Context, repoID int64, model, basis string) (bool, bool, error) {
	var have bool
	if s.hasTable(ctx, "cluster_candidate_generations") {
		if e := s.q().QueryRowContext(ctx, `select exists(select 1 from cluster_candidate_generations where repo_id=?)`, repoID).Scan(&have); e != nil {
			return false, false, e
		}
	}
	if !have {
		saved, e := s.AnalyticsState(ctx, fmt.Sprintf("org_cluster_publisher_v1:%d", repoID))
		if e != nil {
			return false, false, e
		}
		have = saved != ""
	}
	if !have {
		if e := s.q().QueryRowContext(ctx, `select exists(select 1 from cluster_runs where repo_id=? and json_valid(stats_json) and json_type(stats_json,'$.native_producer.scope')='object')`, repoID).Scan(&have); e != nil {
			return false, false, e
		}
	}
	raw, e := s.AnalyticsState(ctx, inboxKey("p", repoID))
	if e != nil || raw == "" {
		return false, have, e
	}
	var en inboxEnrollment
	if json.Unmarshal([]byte(raw), &en) != nil || en.Policy.RepoID != repoID {
		return false, have, errors.New("invalid native cluster enrollment")
	}
	// Any current enrollment protects publication and preview scope, even
	// before the first generation and for an explicitly different model.
	return en.Policy.Model == model && en.Policy.Basis == basis, true, nil
}
func enrolledClusterSourceID(p inboxEnrollment) string {
	source, _ := json.Marshal(struct {
		Policy         InboxPolicy
		Epoch, Journal string
		Generation     int64
	}{p.Policy, p.Epoch, p.JournalEpoch, p.JournalGeneration})
	return clusterHash(source)
}
func (s *Store) EnrolledClusterSourceIdentity(ctx context.Context, id int64) (string, error) {
	p, e := s.inboxLoad(ctx, id)
	if e != nil {
		return "", e
	}
	return enrolledClusterSourceID(p), nil
}
func (s *Store) ReadEnrolledClusterAdmission(ctx context.Context, repoID int64, model, basis, algorithm string, policy ClusterConsumerPolicy) (EnrolledClusterAdmission, error) {
	return s.readEnrolledClusterInputs(ctx, repoID, model, basis, algorithm, policy, nil)
}

// CaptureEnrolledClusterGraph returns exactly the material verified by the
// admission, including its stored vector bytes and native graph text.
func (s *Store) CaptureEnrolledClusterGraph(ctx context.Context, repoID int64, model, basis, algorithm string, policy ClusterConsumerPolicy, graph *EnrolledClusterGraph) (EnrolledClusterAdmission, error) {
	return s.readEnrolledClusterInputs(ctx, repoID, model, basis, algorithm, policy, graph)
}
func (s *Store) readEnrolledClusterInputs(ctx context.Context, repoID int64, model, basis, algorithm string, policy ClusterConsumerPolicy, graph *EnrolledClusterGraph) (out EnrolledClusterAdmission, err error) {
	if s.queries == nil {
		err = s.WithTx(ctx, func(tx *Store) error {
			var e error
			out, e = tx.readEnrolledClusterInputs(ctx, repoID, model, basis, algorithm, policy, graph)
			return e
		})
		return out, err
	}
	p, e := s.inboxLoad(ctx, repoID)
	if e != nil {
		return out, e
	}
	if p.Policy.Model != model || p.Policy.Basis != basis || p.Policy.IncludeClosed || p.Policy.Dimensions <= 0 || basis != "title_original" {
		return out, errors.New("configured cluster scope differs from the native enrollment")
	}
	if e = s.CheckInboxJournal(ctx, p.JournalEpoch, p.JournalGeneration); e != nil {
		return out, e
	}
	if e = s.CheckInboxPolicy(ctx, p.Policy); e != nil {
		return out, e
	}
	// The organization dispatch lease belongs to model/network traffic.
	// Offline clustering uses the last recorded genuine source authority;
	// a later explicit withdrawal or local identity replacement still refuses.
	grantObserved, e := s.recordedClusterGrantTime(ctx, p.Policy)
	if e != nil {
		return out, e
	}
	if e = s.currentNativeRepositoryAuthority(ctx, p.Policy, grantObserved); e != nil {
		return out, e
	}

	observedClock, e := s.clusterRecordedClock(ctx, p.Policy.Repository)
	if e != nil {
		return out, e
	}
	a, e := s.clusterEnrollmentAvailability(ctx, p.Policy, observedClock)
	if e != nil {
		return out, e
	}

	out = EnrolledClusterAdmission{CapturePhysical: policy.Physical, CapturePolicy: policy.Digest, CapturedAt: time.Now().UTC().Format(time.RFC3339Nano), RepoID: repoID, Repository: p.Policy.Repository, Model: model, Basis: basis, Dimensions: p.Policy.Dimensions, Algorithm: algorithm, Epoch: p.Epoch, SourceScope: a, SourceSHA256: enrolledClusterSourceID(p)}
	// Bind the actual native source text hash, graph title/reference fields and
	// exact vector bytes. Unrelated repositories and observation-only touches
	// do not invalidate a capture. No provider calls occur here.
	rows, e := s.q().QueryContext(ctx, `select t.id,t.number,t.kind,t.github_id,t.title,coalesce(t.body,''),coalesce(d.body,t.body,''),coalesce(d.raw_text,t.body,''),coalesce(v.content_hash,''),coalesce(v.dimensions,0),coalesce(v.vector_backend,''),v.vector_json,receipt.value,queued.name is not null,waiting.name is not null,exists(select 1 from thread_exclusions x where x.repository=lower(?) and x.number=t.number) from threads t left join documents d on d.thread_id=t.id left join thread_vectors v on v.thread_id=t.id and v.model=? and v.basis=? left join analytics_collection_state receipt on receipt.name='native_embed_inbox_v1:r:'||t.repo_id||':'||t.id left join analytics_collection_state queued on queued.name='native_embed_inbox_v1:q:'||t.repo_id||':'||t.id left join analytics_collection_state waiting on waiting.name='native_embed_inbox_v1:w:'||t.repo_id||':'||t.id where t.repo_id=? and t.state='open' and t.closed_at_local is null order by t.id`, out.Repository, model, basis, repoID)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	if graph != nil {
		*graph = EnrolledClusterGraph{Threads: map[int64]Thread{}, Packed: map[int64]string{}}
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	if e = enc.Encode([]string{algorithm, out.SourceSHA256, a.SemanticDigest, policy.Digest, policy.Physical}); e != nil {
		return out, e
	}
	for rows.Next() {
		var id int64
		var n, dim int
		var kind, provider, title, body, docbody, raw, hash, backend string
		var packed, receipt []byte
		var queued, waiting bool
		var held bool
		if e = rows.Scan(&id, &n, &kind, &provider, &title, &body, &docbody, &raw, &hash, &dim, &backend, &packed, &receipt, &queued, &waiting, &held); e != nil {
			return out, e
		}
		out.SourceScope.Scope.Population.NativeEligible++
		if held || policy.Excluded[id] {
			return out, errors.New("excluded parent remains materialized in native cluster scope")
		}
		if a.Blocked[id] {
			out.SourceScope.Scope.Population.UnavailableInScope++
			continue
		}
		var proof InboxJob
		if queued || waiting || json.Unmarshal(receipt, &proof) != nil || proof.RepoID != repoID || proof.ThreadID != id || proof.Number != int64(n) || proof.Kind != kind || proof.ProviderThreadID != provider || proof.Epoch != p.Epoch || proof.Hash != hash {
			return out, fmt.Errorf("%w: outstanding or unbound evidence", ErrUnreadyClusterVector)
		}

		text, _, e := embeddingTextForBasisWithMeta(basis, title, docbody, raw, "", "")
		if e != nil {
			return out, e
		}
		if text == "" || hash != embeddingContentHash(basis, model, text) || dim != out.Dimensions || (backend != "openai" && backend != "exact") {
			return out, fmt.Errorf("%w: configured vector absent or stale", ErrUnreadyClusterVector)
		}
		digest := clusterHash(packed)
		vec, e := decodeStoredVector(packed)
		if e != nil || len(vec) != dim {
			return out, errors.New("malformed configured native cluster vector")
		}
		nonzero := false
		for _, component := range vec {
			if math.IsNaN(component) || math.IsInf(component, 0) {
				return out, errors.New("non-finite native cluster vector")
			}
			nonzero = nonzero || component != 0
		}
		if !nonzero {
			return out, errors.New("zero native cluster vector")
		}
		if e = enc.Encode([]any{id, n, kind, provider, title, body, hash, backend, digest}); e != nil {
			return out, e
		}
		if graph != nil {
			graph.Vectors = append(graph.Vectors, ThreadVector{ThreadID: id, Model: model, Basis: basis, Dimensions: dim, ContentHash: hash, Backend: backend, Vector: vec})
			graph.Threads[id] = Thread{ID: id, RepoID: repoID, Number: n, GitHubID: provider, Kind: kind, Title: title, Body: body}
			graph.Packed[id] = digest
		}
		out.Selected = append(out.Selected, id)
	}
	if e = rows.Err(); e != nil {
		return out, e
	}
	out.InputSHA256 = hex.EncodeToString(h.Sum(nil))

	out.SourceScope.Scope.Population.Selected = len(out.Selected)
	return out, nil
}
func (s *Store) PublishEnrolledClusters(ctx context.Context, want EnrolledClusterAdmission, inputs []DurableClusterInput, retire bool, loadPolicy func(*Store) (ClusterConsumerPolicy, error)) (EnrolledClusterPublished, error) {
	return s.publishEnrolledClusters(ctx, want, inputs, retire, loadPolicy, false, nil)
}

// PublishCurrentEnrolledClusters captures final source changes under the
// native writer reservation and lets the CLI update only the affected pairs.
func (s *Store) PublishCurrentEnrolledClusters(ctx context.Context, want EnrolledClusterAdmission, inputs []DurableClusterInput, retire bool, loadPolicy func(*Store) (ClusterConsumerPolicy, error), liveManifest bool, refresh EnrolledClusterRefresh) (EnrolledClusterPublished, error) {
	if refresh == nil {
		return EnrolledClusterPublished{}, errors.New("missing native cluster refresh")
	}
	return s.publishEnrolledClusters(ctx, want, inputs, retire, loadPolicy, liveManifest, refresh)
}
func (s *Store) publishEnrolledClusters(ctx context.Context, initial EnrolledClusterAdmission, initialInputs []DurableClusterInput, retire bool, loadPolicy func(*Store) (ClusterConsumerPolicy, error), liveManifest bool, refresh EnrolledClusterRefresh) (out EnrolledClusterPublished, err error) {
	var live bool
	if refresh != nil {
		deadline, active, e := s.clusterWriterWindow(ctx, initial, liveManifest)
		if e != nil {
			return out, e
		}
		live = active
		if live {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
	}
	err = s.WithTx(ctx, func(tx *Store) error {
		want, inputs := initial, initialInputs
		var current *EnrolledClusterGraph
		if refresh != nil {
			// Reserve the native writer before taking the final SQLite snapshot.
			// This statement changes no row and fires no journal trigger.
			if _, e := tx.q().ExecContext(ctx, "update analytics_collection_state set value=value where 0"); e != nil {
				return e
			}
			if live {
				lockedEnd, _, e := tx.clusterWriterWindow(ctx, want, true)
				if e != nil {
					return e
				}
				planned, ok := ctx.Deadline()
				if !ok || lockedEnd.Before(planned) {
					return ErrClusterWriterWindow
				}
			}
			current = &EnrolledClusterGraph{}
		}
		policy, e := loadPolicy(tx)
		if e != nil {
			return e
		}
		got, e := tx.readEnrolledClusterInputs(ctx, want.RepoID, want.Model, want.Basis, want.Algorithm, policy, current)
		if e != nil {
			return e
		}
		if got.SourceSHA256 != want.SourceSHA256 || got.CapturePhysical != want.CapturePhysical || got.CapturePolicy != want.CapturePolicy {
			return errors.New("native cluster owner changed during graph computation")
		}
		if got.InputSHA256 != want.InputSHA256 {
			if refresh == nil || len(got.Selected) == 0 {
				return errors.New("native cluster inputs changed during graph computation")
			}
			inputs, e = refresh(got, current)
			if e != nil {
				return e
			}
		}
		// Current selection and curation are read under the publishing transaction.
		var previousRun, previousGeneration int64
		var previous string
		var prior *ClusterScope
		e = tx.q().QueryRowContext(ctx, `select r.id,g.id,r.stats_json from cluster_candidate_selection sel join cluster_candidate_generations g on g.id=sel.generation_id and g.repo_id=sel.repo_id join cluster_runs r on r.id=g.run_id and r.repo_id=sel.repo_id where sel.repo_id=?`, want.RepoID).Scan(&previousRun, &previousGeneration, &previous)
		if errors.Is(e, sql.ErrNoRows) {
			var historical int
			if e = tx.q().QueryRowContext(ctx, "select count(*) from cluster_candidate_generations where repo_id=?", want.RepoID).Scan(&historical); e != nil {
				return e
			}
			if historical != 0 {
				return errors.New("authoritative native cluster selection missing or inconsistent")
			}
			// An enrolled source can create its first generation from genuine
			// source admission. A pre-generation scoped run still owns curation.
			e = tx.q().QueryRowContext(ctx, "select id,stats_json from cluster_runs where repo_id=? and json_valid(stats_json) and json_type(stats_json,'$.native_producer.scope')='object' order by id desc limit 1", want.RepoID).Scan(&previousRun, &previous)
			if errors.Is(e, sql.ErrNoRows) {
				e = nil
			}
		}
		if e != nil {
			return e
		}
		if previousRun > 0 {
			prior, e = decodeClusterScope([]byte(previous), previousRun, want.Repository)
			if e != nil || prior == nil {
				return errors.New("previous native cluster selection lacks valid scope")
			}
		}

		// The selected pointer can be rolled back independently of curation.
		// Carry previously protected identities through that selection, including
		// periods in which their members are absent from the open population.
		lockKey := fmt.Sprintf("org_cluster_identity_protection_v1:%d", want.RepoID)
		protection, e := tx.AnalyticsState(ctx, lockKey)
		if e != nil {
			return e
		}
		priorIDs := map[int64]bool{}
		if protection != "" && json.Unmarshal([]byte(protection), &priorIDs) != nil {
			return errors.New("invalid native cluster identity protection")
		}

		if prior != nil && prior.Quarantine != nil {
			for _, c := range prior.Quarantine.Components {
				for _, raw := range c.ClusterIDs {
					id, e := strconv.ParseInt(raw, 10, 64)
					if e != nil || id <= 0 {
						return errors.New("invalid prior quarantine group reference")
					}
					priorIDs[id] = true
				}
			}
		}
		groups, e := tx.ClusterIdentityMetadata(ctx, want.RepoID)
		if e != nil {
			return e
		}
		// Existing similarity rows and previously quarantined identities cannot be
		// removed or reassigned by a model transition.
		legacy, e := tx.q().QueryContext(ctx, "select id from cluster_groups where repo_id=? and cluster_type='similarity'", want.RepoID)
		if e != nil {
			return e
		}
		for legacy.Next() {
			var id int64
			if e = legacy.Scan(&id); e != nil {
				legacy.Close()
				return e
			}
			priorIDs[id] = true
		}
		e = legacy.Err()
		legacy.Close()
		if e != nil {
			return e
		}
		for i := range groups {
			groups[i].Protected = groups[i].Protected || priorIDs[groups[i].ID]
		}
		var latestRaw string
		var latestRun, latestGeneration int64
		e = tx.q().QueryRowContext(ctx, `select r.id,g.id,r.stats_json from cluster_candidate_generations g join cluster_runs r on r.id=g.run_id and r.repo_id=g.repo_id where g.repo_id=? order by g.id desc limit 1`, want.RepoID).Scan(&latestRun, &latestGeneration, &latestRaw)
		if errors.Is(e, sql.ErrNoRows) && previousGeneration == 0 {
			e = nil
			latestRun = previousRun
			latestRaw = previous
		}
		if e != nil {
			return e
		}
		if latestRun != previousRun {
			active, e := decodeClusterScope([]byte(latestRaw), latestRun, want.Repository)
			if e != nil {
				return e
			}
			if active != nil && active.Quarantine != nil {
				for _, component := range active.Quarantine.Components {
					for _, raw := range component.ClusterIDs {
						id, e := strconv.ParseInt(raw, 10, 64)
						if e != nil || id < 1 {
							return errors.New("invalid native quarantine identity")
						}
						priorIDs[id] = true
					}
				}
			}
			for j := range groups {
				groups[j].Protected = groups[j].Protected || priorIDs[groups[j].ID]
			}
		}
		before, e := tx.qualifiedClusterState(ctx, want.RepoID)
		if e != nil {
			return e
		}
		var old struct {
			Native struct {
				Input            string `json:"input_sha256"`
				State            string `json:"state_sha256"`
				Algorithm        string `json:"algorithm"`
				ComputedClusters int    `json:"computed_clusters"`
				ComputedMembers  int    `json:"computed_members"`
			} `json:"native_producer"`
			Clusters int `json:"cluster_count"`
			Members  int `json:"member_count"`
		}
		if latestRaw != "" {
			if e = json.Unmarshal([]byte(latestRaw), &old); e != nil {
				return e
			}
		}
		if prior != nil && previousGeneration > 0 && old.Native.Input == got.InputSHA256 && old.Native.State == before && old.Native.Algorithm == want.Algorithm {
			out = EnrolledClusterPublished{SaveDurableClustersResult: SaveDurableClustersResult{RunID: latestRun, ClusterCount: old.Clusters, MemberCount: old.Members}, GenerationID: latestGeneration, SelectedGenerationID: previousGeneration, ComputedClusters: old.Native.ComputedClusters, ComputedMembers: old.Native.ComputedMembers, Scope: *prior}
			lastScope, e := decodeClusterScope([]byte(latestRaw), latestRun, want.Repository)
			if e != nil || lastScope == nil {
				return errors.New("native no-op analysis lacks a qualified scope")
			}
			out.Scope = *lastScope
			return nil
		}
		plan, e := PlanClusterQuarantine(want.RepoID, inputs, got.Selected, groups)
		if e != nil {
			return e
		}
		plan.InputSHA256 = got.InputSHA256
		plan.StateSHA256 = before
		plan.SourceIdentitySHA256 = got.SourceSHA256
		plan.AvailabilitySHA256 = got.SourceScope.SemanticDigest
		plan.ProtectedPreimageSHA256, e = tx.ClusterQuarantineRowHash(ctx, want.RepoID, plan.PreservedGroupIDs)
		if e != nil {
			return e
		}
		proofBytes, proof, e := plan.Proof()
		if e != nil {
			return e
		}
		saved, e := tx.ApplyQualifiedClusterPublication(ctx, QualifiedClusterPublication{RepoID: want.RepoID, InputSHA256: got.InputSHA256, Algorithm: want.Algorithm, Model: want.Model, Basis: want.Basis, Dimensions: want.Dimensions, RetireMissing: retire, Availability: got.SourceScope, SourceClock: &LocalClusterSourceClock{Format: localClusterSourceClockFormat, QualifiedAt: got.SourceScope.AdmissionAt, CapturedAt: want.CapturedAt, RevalidatedAt: got.CapturedAt, SourceIdentitySHA256: got.SourceSHA256}}, inputs, plan, proof)
		if e != nil {
			return e
		}
		for _, id := range plan.PreservedGroupIDs {
			priorIDs[id] = true
		}
		if e = tx.SetAnalyticsState(ctx, fmt.Sprintf("org_cluster_publisher_v1:%d", want.RepoID), want.Model+"/"+want.Basis); e != nil {
			return e
		}
		savedProtection, _ := json.Marshal(priorIDs)
		if e = tx.SetAnalyticsState(ctx, lockKey, string(savedProtection)); e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(ctx, "org_cluster_quarantine_witness_v1:"+proof, string(proofBytes)); e != nil {
			return e
		}
		after, e := tx.qualifiedClusterState(ctx, want.RepoID)
		if e != nil {
			return e
		}
		if _, e = tx.q().ExecContext(ctx, "update cluster_runs set stats_json=json_set(stats_json,'$.native_producer.state_sha256',?) where id=?", after, saved.RunID); e != nil {
			return e
		}
		var stats string
		out = EnrolledClusterPublished{SaveDurableClustersResult: saved, ComputedClusters: len(inputs), ComputedMembers: len(got.Selected)}
		e = tx.q().QueryRowContext(ctx, `select g.id,r.stats_json from cluster_candidate_selection s join cluster_candidate_generations g on g.id=s.generation_id and g.repo_id=s.repo_id join cluster_runs r on r.id=g.run_id and r.repo_id=s.repo_id where s.repo_id=? and g.run_id=?`, want.RepoID, saved.RunID).Scan(&out.GenerationID, &stats)
		if e != nil {
			return e
		}
		scope, e := decodeClusterScope([]byte(stats), saved.RunID, want.Repository)
		if e != nil {
			return e
		}
		if scope == nil {
			return fmt.Errorf("missing new cluster scope for run %d", saved.RunID)
		}
		out.Scope = *scope
		out.SelectedGenerationID = out.GenerationID
		finalPolicy, e := loadPolicy(tx)
		if e != nil {
			return e
		}
		if finalPolicy.Digest != policy.Digest || finalPolicy.Physical != policy.Physical {
			return errors.New("cluster owner policy or archive changed during settlement")
		}
		return nil
	})
	return out, err
}

type ClusterConsumerPolicy struct {
	Digest   string
	Physical string
	Excluded map[int64]bool
}

func ParseClusterConsumerPolicy(raw []byte) (ClusterConsumerPolicy, error) {
	var result ClusterConsumerPolicy
	var p struct {
		Format, Dataset string
		IDs             []string `json:"excluded_thread_ids"`
	}
	if len(raw) > 1<<20 || json.Unmarshal(raw, &p) != nil || p.Format != "gitcrawl.embedding.exclusions.v1" || p.Dataset != "gitcrawl/history/threads" || p.IDs == nil {
		return result, errors.New("invalid native cluster consumer exclusions")
	}
	result.Excluded = map[int64]bool{}
	for _, v := range p.IDs {
		id, e := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if e != nil || id <= 0 || strconv.FormatInt(id, 10) != v || result.Excluded[id] {
			return ClusterConsumerPolicy{}, errors.New("invalid native excluded thread identity")
		}
		result.Excluded[id] = true
	}
	result.Digest = clusterHash(raw)
	return result, nil
}

var ErrUnreadyClusterVector = errors.New("native cluster vector not ready")
var ErrUnreadyClusterSource = errors.New("source has no recently verified full cluster frontier")

func (s *Store) clusterEnrollmentAvailability(ctx context.Context, p InboxPolicy, now time.Time) (ClusterAvailability, error) {
	raw, e := s.AnalyticsState(ctx, "org_watch_slice_v1:"+p.ProviderID)
	if e != nil {
		return ClusterAvailability{}, e
	}
	if raw == "" {
		return s.ReadClusterAvailability(ctx, p.Repository, now)
	}
	var checkpoint struct {
		Repo struct {
			ID               int64
			NodeID, FullName string
		} `json:"repository"`
		Through string `json:"through"`
		Lanes   []struct {
			Pending              []int
			Owed, Members, Total int
		} `json:"lanes"`
	}
	if json.Unmarshal([]byte(raw), &checkpoint) != nil || strconv.FormatInt(checkpoint.Repo.ID, 10) != p.ProviderID || checkpoint.Repo.NodeID != p.NodeID || checkpoint.Repo.FullName != p.Repository {
		return ClusterAvailability{}, errors.New("cluster source peer identity changed")
	}
	if len(checkpoint.Lanes) != 2 {
		return ClusterAvailability{}, ErrUnreadyClusterSource
	}
	for _, l := range checkpoint.Lanes {
		if len(l.Pending) > 0 || l.Owed > 0 || l.Members != l.Total {
			return ClusterAvailability{}, ErrUnreadyClusterSource
		}
	}
	debt, e := s.AnalyticsCoreOutstanding(ctx, p.Repository)
	if e != nil {
		return ClusterAvailability{}, e
	}
	excluded, e := s.OwnerExcludedCount(ctx, p.Repository, false)
	if e != nil {
		return ClusterAvailability{}, e
	}
	if debt != 0 || excluded != 0 {
		return ClusterAvailability{}, ErrUnreadyClusterSource
	}
	if checkpoint.Through == "" {
		return ClusterAvailability{}, ErrUnreadyClusterSource
	}
	ok, e := s.ConfirmedOrgHistoryThrough(ctx, p.Repository, checkpoint.Through)
	if e != nil || !ok {
		return ClusterAvailability{}, errors.Join(ErrUnreadyClusterSource, e)
	}
	var through, observed string
	e = s.q().QueryRowContext(ctx, "select through,observed_at from "+s.currentSource(ctx, "analytics_coverage")+" where repository=? and complete=1", p.Repository).Scan(&through, &observed)
	if e != nil {
		return ClusterAvailability{}, errors.Join(ErrUnreadyClusterSource, e)
	}
	t, te := time.Parse(time.RFC3339Nano, through)
	v, ve := time.Parse(time.RFC3339Nano, observed)
	if te != nil || ve != nil || through != checkpoint.Through || v.Before(t) || v.After(now) || now.Sub(t) > OrgVerifiedClusterCoverageInterval {
		return ClusterAvailability{}, ErrUnreadyClusterSource
	}
	scope := ClusterScope{Format: ClusterScopeFormat, Mode: "full-native", Repository: p.Repository, PolicyVersion: 1, PolicyDigest: ClusterAvailabilityPolicyDigest(), SourceAsOf: ClusterScopeClock{through, observed}, ProviderComplete: true, FullNativeScopeComplete: true, SelectedInputComplete: true}
	return ClusterAvailability{AdmissionAt: now.UTC().Format(time.RFC3339Nano), Scope: scope, SemanticDigest: clusterHash([]byte("verified-organization-history/" + p.ProviderID)), Blocked: map[int64]bool{}, Unavailable: []ClusterUnavailableBinding{}}, nil
}

func (s *Store) recordedClusterGrantTime(ctx context.Context, p InboxPolicy) (time.Time, error) {
	org, _, ok := strings.Cut(p.Repository, "/")
	if !ok {
		return time.Time{}, errors.New("invalid enrolled organization")
	}
	raw, e := s.AnalyticsState(ctx, "org_watch_public_v1:"+org)
	if e != nil {
		return time.Time{}, e
	}
	var v struct {
		Observed string `json:"observed_at"`
	}
	if json.Unmarshal([]byte(raw), &v) != nil {
		return time.Time{}, errors.New("missing recorded public repository grant")
	}
	at, e := time.Parse(time.RFC3339Nano, v.Observed)
	if e != nil || at.After(time.Now()) {
		return time.Time{}, errors.New("invalid native repository grant observation")
	}
	return at, nil
}
func (s *Store) clusterRecordedClock(ctx context.Context, repo string) (time.Time, error) {
	// Validate source-owned freshness at its recorded observation. A clock
	// injected by an operator or the age of a disconnected copy cannot move it.
	var through, observed string
	e := s.q().QueryRowContext(ctx, "select through,observed_at from "+s.currentSource(ctx, "analytics_coverage")+" where repository=?", repo).Scan(&through, &observed)
	if errors.Is(e, sql.ErrNoRows) {
		return time.Time{}, ErrUnreadyClusterSource
	}
	if e != nil {
		return time.Time{}, e
	}
	t, e := time.Parse(time.RFC3339Nano, through)
	if e != nil {
		return time.Time{}, ErrUnreadyClusterSource
	}
	at, e := time.Parse(time.RFC3339Nano, observed)
	if e != nil || t.After(at) || at.After(time.Now()) {
		return time.Time{}, ErrUnreadyClusterSource
	}
	// The peer's two-lane durable slice is its own publication.
	var peer bool
	e = s.q().QueryRowContext(ctx, `select exists(select 1 from repositories r join analytics_collection_state c on c.name='org_watch_slice_v1:'||r.github_repo_id where r.full_name=? and c.value<>'')`, repo).Scan(&peer)
	if e != nil {
		return time.Time{}, e
	}
	if peer {
		return at, nil
	}
	// A normal poll can commit its issue and PR discovery evidence on
	// either side of the split coverage-row observation. Qualify the actual
	// tuple as of its latest recorded constituent, without refreshing any
	// clock or treating a failed or stale discovery as successful.
	latest := at
	consider := func(raw string) error {
		if raw == "" {
			return nil
		}
		v, e := time.Parse(time.RFC3339Nano, raw)
		if e != nil || v.After(time.Now()) {
			return errors.New("invalid source collection clock")
		}
		if v.After(latest) {
			latest = v
		}
		return nil
	}
	for _, lane := range []string{"issues", "pullRequests"} {
		v, e := s.AnalyticsState(ctx, "through:"+repo+":"+lane)
		if e != nil {
			return time.Time{}, e
		}
		if e = consider(v); e != nil {
			return time.Time{}, e
		}
	}
	rows, e := s.q().QueryContext(ctx, `select operation,finished_at from analytics_fetch_attempts where repository=? and number=0 order by id desc limit 64`, repo)
	if e != nil {
		return time.Time{}, e
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var op, when string
		if e = rows.Scan(&op, &when); e != nil {
			return time.Time{}, e
		}
		if seen[op] || (op != "discover_issues" && op != "discover_pullRequests") {
			continue
		}
		seen[op] = true
		if e = consider(when); e != nil {
			return time.Time{}, e
		}
		if len(seen) == 2 {
			break
		}
	}
	if e = rows.Err(); e != nil {
		return time.Time{}, e
	}
	return latest, nil
}

// The TUI renders durable group rows and reports the independently selected
// computed generation. One indexed lookup keeps this off the expensive graph
// and history paths when opening the browser.
func (s *Store) ClusterDisplaySelection(ctx context.Context, rid int64) (generation, run int64, err error) {
	if !s.hasTable(ctx, "cluster_candidate_selection") {
		return 0, 0, nil
	}
	e := s.q().QueryRowContext(ctx, `select g.id,g.run_id from cluster_candidate_selection c join cluster_candidate_generations g on g.id=c.generation_id and g.repo_id=c.repo_id join cluster_runs r on r.id=g.run_id and r.repo_id=c.repo_id where c.repo_id=?`, rid).Scan(&generation, &run)
	if errors.Is(e, sql.ErrNoRows) {
		return 0, 0, nil
	}
	return generation, run, e
}

// An optional operator file can further restrict the producer's owner policy.
func (p ClusterConsumerPolicy) Including(a ClusterConsumerPolicy) ClusterConsumerPolicy {
	if a.Digest == p.Digest {
		return p
	}
	next := map[int64]bool{}
	for n := range p.Excluded {
		next[n] = true
	}
	for n := range a.Excluded {
		next[n] = true
	}
	p.Excluded = next
	p.Digest = clusterHash([]byte(p.Digest + "/" + a.Digest))
	return p
}

// Computed-only views use the same actual owner, independent consumer and
// source restrictions. Keep an unverified parent out of preview aggregates.
func (s *Store) ClusterPreviewMembers(ctx context.Context, repoID int64, repository string, closed bool, policy ClusterConsumerPolicy) (map[int64]bool, error) {
	raw, e := s.AnalyticsState(ctx, inboxKey("p", repoID))
	if e != nil {
		return nil, e
	}
	if raw != "" {
		en, e := s.inboxLoad(ctx, repoID)
		if e != nil {
			return nil, e
		}
		at, e := s.recordedClusterGrantTime(ctx, en.Policy)
		if e != nil {
			return nil, e
		}
		if e = s.currentNativeRepositoryAuthority(ctx, en.Policy, at); e != nil {
			return nil, e
		}
	} else {
		owner, _, ok := strings.Cut(repository, "/")
		if !ok {
			return nil, errors.New("invalid local cluster owner")
		}
		var provider, node string
		var public bool
		if e = s.q().QueryRowContext(ctx, "select github_repo_id,coalesce(json_extract(raw_json,'$.node_id'),''),coalesce(json_extract(raw_json,'$.private')=0,0) from repositories where id=? and full_name=?", repoID, repository).Scan(&provider, &node, &public); e != nil {
			return nil, e
		}
		if !public || node == "" || provider == "" {
			return nil, errors.New("protected native cluster source has no retained public binding")
		}
		grant, e := s.AnalyticsState(ctx, "org_watch_public_v1:"+owner)
		if e != nil {
			return nil, e
		}
		if grant != "" {
			var g struct {
				OrgID string `json:"org_id"`
			}
			if json.Unmarshal([]byte(grant), &g) != nil {
				return nil, errors.New("invalid stored cluster authority")
			}
			p := InboxPolicy{OrgID: g.OrgID, ProviderID: provider, RepoID: repoID, NodeID: node, Repository: repository}
			at, e := s.recordedClusterGrantTime(ctx, p)
			if e != nil {
				return nil, e
			}
			if e = s.currentNativeRepositoryAuthority(ctx, p, at); e != nil {
				return nil, e
			}
		}
	}

	allowed := map[int64]bool{}
	rows, e := s.q().QueryContext(ctx, `select t.id from threads t where t.repo_id=? and (? or (t.state='open' and t.closed_at_local is null)) and not exists(select 1 from thread_exclusions x where x.repository=lower(?) and x.number=t.number) and not exists(select 1 from thread_excluded_nodes n where n.node_id=json_extract(t.raw_json,'$.node_id')) and not exists(select 1 from analytics_retries a where a.repository=? and a.number=t.number and a.operation<>'review_state' and a.resolved_at is null)`, repoID, closed, repository, repository)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if e = rows.Scan(&id); e != nil {
			return nil, e
		}
		if !policy.Excluded[id] {
			allowed[id] = true
		}
	}
	return allowed, rows.Err()
}
