package cli

import (
	"errors"
	"slices"
	"strconv"

	"github.com/openclaw/gitcrawl/internal/store"
)

type clusterDraftReconciliation struct {
	Profile             string                             `json:"profile"`
	Repository          string                             `json:"repository"`
	GitHubRepositoryID  string                             `json:"github_repository_id"`
	GenerationSHA256    string                             `json:"generation_sha256"`
	SnapshotID          string                             `json:"snapshot_id"`
	IdentitySHA256      string                             `json:"retained_identity_sha256"`
	PlannerSHA256       string                             `json:"quarantine_plan_sha256"`
	MatchedThreads      int                                `json:"matched_retained_threads"`
	UnmatchedIdentities int                                `json:"unmatched_retained_threads"`
	MissingThreads      int                                `json:"missing_draft_threads"`
	Targets             []clusterDraftTarget               `json:"proposed_targets"`
	Quarantines         []store.ClusterQuarantineComponent `json:"quarantines"`
	PreservedClusterIDs []string                           `json:"reserved_cluster_ids"`
	PublicationReady    bool                               `json:"publication_ready"`
}

type clusterDraftTarget struct {
	CandidateKey string `json:"candidate_key"`
	ClusterID    int64  `json:"existing_cluster_id,string,omitempty"`
}

// Ignore local row numbering when finding overlap. A retained thread with no
// provider match can still reserve topology, but its temporary planner ID must
// never coincide with a PostgreSQL draft ID.
func reconcileDraftIdentities(repoID int64, draft *clusterGraphCandidate, current map[int64]store.ClusterThreadIdentity, retained store.RetainedClusterIdentities) (clusterDraftReconciliation, error) {
	out := clusterDraftReconciliation{Profile: "gitcrawl.cluster-draft-reconciliation.v1", IdentitySHA256: retained.SHA256, MissingThreads: draft.MissingThreads,
		Targets: []clusterDraftTarget{}, PreservedClusterIDs: []string{}}
	byProvider := make(map[store.ClusterThreadIdentity]int64, len(current))
	for id, thread := range current {
		thread.ID = 0
		if byProvider[thread] != 0 {
			return out, errors.New("draft contains a duplicate GitHub thread identity")
		}
		byProvider[thread] = id
	}
	remap := make(map[int64]int64, len(retained.Threads))
	retainedProviders := make(map[store.ClusterThreadIdentity]bool, len(retained.Threads))
	placeholderID := int64(1)
	for _, thread := range retained.Threads {
		oldID := thread.ID
		thread.ID = 0
		if retainedProviders[thread] {
			return out, errors.New("retained archive has ambiguous GitHub thread identities")
		}
		retainedProviders[thread] = true
		id := byProvider[thread]
		if id > 0 {
			out.MatchedThreads++
		} else {
			for {
				if _, used := current[placeholderID]; !used {
					break
				}
				placeholderID++
			}
			id = placeholderID
			placeholderID++
			out.UnmatchedIdentities++
		}
		remap[oldID] = id
	}
	inputs := make([]store.DurableClusterInput, 0, len(draft.Groups))
	selected := make([]int64, 0, len(current))
	representatives := make(map[string]int64, len(draft.Groups))
	for _, group := range draft.Groups {
		identity := durableClusterRepresentative(repoID, group.Representative)
		if identity.Hash != group.Key {
			return out, errors.New("draft cluster key does not match its pinned representative")
		}
		representatives[group.Key] = group.Representative
		input := store.DurableClusterInput{StableKey: identity.Hash, StableSlug: store.HumanKeyStableSlug(identity), ClusterType: group.Type, RepresentativeThreadID: group.Representative}
		for _, member := range group.Members {
			selected = append(selected, member.ThreadID)
			input.Members = append(input.Members, store.DurableClusterMemberInput{ThreadID: member.ThreadID, Role: member.Role, ScoreToRepresentative: member.Score})
		}
		inputs = append(inputs, input)
	}
	groups := make([]store.ClusterIdentityMetadata, 0, len(retained.Groups))
	for _, old := range retained.Groups {
		old.Representative = remap[old.Representative]
		old.ActiveMembers = slices.Clone(old.ActiveMembers)
		old.LocalRemoved = slices.Clone(old.LocalRemoved)
		for i, id := range old.ActiveMembers {
			old.ActiveMembers[i] = remap[id]
			// A partial draft may not replace an old membership it didn't score.
			_, matched := current[old.ActiveMembers[i]]
			old.Protected = old.Protected || !matched
		}
		for i, id := range old.LocalRemoved {
			old.LocalRemoved[i] = remap[id]
		}
		if proposed, ok := representatives[old.Key]; ok && proposed != old.Representative {
			old.Protected = true
		}
		groups = append(groups, old)
		out.PreservedClusterIDs = append(out.PreservedClusterIDs, strconv.FormatInt(old.ID, 10))
	}
	plan, err := store.PlanClusterQuarantine(repoID, inputs, selected, groups)
	if err != nil {
		return out, err
	}
	plan.SourceIdentitySHA256 = retained.SHA256
	_, out.PlannerSHA256, err = plan.Proof()
	if err != nil {
		return out, err
	}
	for _, target := range plan.Targets {
		out.Targets = append(out.Targets, clusterDraftTarget{target.CandidateKey, target.ClusterID})
	}
	out.Quarantines = plan.Components
	return out, nil
}
