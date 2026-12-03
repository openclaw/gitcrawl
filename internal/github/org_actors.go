package github

import (
	"context"
	"slices"
	"strings"
)

type orgActorsKey struct{}

// WithOrgActors limits source-node actor evidence to public repositories for
// which admit confirms the same-response GraphQL repository node ID and
// nameWithOwner. A nil callback denies every source. Profile lookups request
// only public actor fields and do not use repository admission.
func WithOrgActors(ctx context.Context, admit func(nodeID, fullName string) bool) context.Context {
	return context.WithValue(ctx, orgActorsKey{}, admit)
}

var actorSourceTypes = [...]string{"Issue", "PullRequest", "IssueComment", "PullRequestReview", "PullRequestReviewComment"}

func actorSourceFields(scoped bool) string {
	var fragments []string
	for _, kind := range actorSourceTypes {
		fields := `author{login __typename ... on Node{id}}`
		if scoped {
			repo := `repository{id nameWithOwner isPrivate visibility}`
			if actorRepoViaPullRequest(kind) {
				repo = "pullRequest{" + repo + "}"
			}
			fields += " " + repo
		}
		fragments = append(fragments, "... on "+kind+" {"+fields+"}")
	}
	return strings.Join(fragments, " ")
}

func actorRepoViaPullRequest(kind string) bool {
	return kind == "PullRequestReview" || kind == "PullRequestReviewComment"
}

func admitActorSource(node map[string]any, admit func(string, string) bool) bool {
	kind := historyString(node["__typename"])
	parent := node
	if actorRepoViaPullRequest(kind) {
		parent = historyMap(node["pullRequest"])
	}
	r := historyMap(parent["repository"])
	id, name := historyString(r["id"]), historyString(r["nameWithOwner"])
	return admit != nil && slices.Contains(actorSourceTypes[:], kind) && id != "" && name != "" && isGraphPublic(r) && admit(id, name)
}

// The store retains raw_json, so don't forward unrequested profile fields.
func orgActorProfile(n map[string]any) map[string]any {
	out := map[string]any{"id": n["id"], "__typename": historyString(n["__typename"])}
	keys := []string{"login", "url"}
	switch n["__typename"] {
	case "User":
		keys = append(keys, "name", "bio", "createdAt")
	case "Bot", "Mannequin":
		keys = append(keys, "createdAt")
	}
	for _, k := range keys {
		if v, ok := n[k]; ok {
			if _, text := v.(string); text || v == nil {
				out[k] = v
			}
		}
	}
	return out
}
