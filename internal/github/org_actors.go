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

func actorType(v any) bool {
	switch historyString(v) {
	case "User", "Organization", "Bot", "Mannequin", "EnterpriseUserAccount":
		return true
	}
	return false
}

// The store persists raw_json. Rebuild each level from typed, requested fields;
// a successful repository admission does not authorize other response fields.
func orgActorSource(node map[string]any, admit func(string, string) bool) map[string]any {
	kind := historyString(node["__typename"])
	parent := node
	if actorRepoViaPullRequest(kind) {
		parent = historyMap(node["pullRequest"])
	}
	r := historyMap(parent["repository"])
	id, name := historyString(r["id"]), historyString(r["nameWithOwner"])
	if admit == nil || !slices.Contains(actorSourceTypes[:], kind) || !orgNodeID.MatchString(id) || name == "" || !isGraphPublic(r) || !admit(id, name) {
		return nil
	}
	repo := map[string]any{"id": id, "nameWithOwner": name, "visibility": "PUBLIC", "isPrivate": false}
	out := map[string]any{"id": node["id"], "__typename": kind, "author": nil}
	if actorRepoViaPullRequest(kind) {
		out["pullRequest"] = map[string]any{"repository": repo}
	} else {
		out["repository"] = repo
	}
	raw, present := node["author"]
	if !present {
		return nil
	}
	if raw != nil {
		a := historyMap(raw)
		actorID, login := historyString(a["id"]), historyString(a["login"])
		if !orgNodeID.MatchString(actorID) || login == "" || !actorType(a["__typename"]) {
			return nil
		}
		out["author"] = map[string]any{"id": actorID, "login": login, "__typename": a["__typename"]}
	}
	return out
}

// The store retains raw_json, so don't forward unrequested profile fields.
func orgActorProfile(n map[string]any) map[string]any {
	if !actorType(n["__typename"]) || historyString(n["login"]) == "" || historyString(n["url"]) == "" {
		return nil
	}
	out := map[string]any{"id": n["id"], "__typename": historyString(n["__typename"])}
	keys := []string{"login", "url"}
	switch n["__typename"] {
	case "User":
		keys = append(keys, "name", "bio", "createdAt")
	case "Bot", "Mannequin":
		keys = append(keys, "createdAt")
	}
	for _, k := range keys {
		v, present := n[k]
		if _, text := v.(string); !present || (!text && v != nil) {
			return nil
		}
		out[k] = v
	}
	return out
}
