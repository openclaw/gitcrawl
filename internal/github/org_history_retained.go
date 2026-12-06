package github

import (
	"bytes"
	"fmt"
	"time"
)

// This decodes a retained, SHA-verified native observation without transport.
// The original complete child sets are historical evidence even when a later
// provider or native observation has changed.
type RetainedOrgParent struct {
	Number, Comments    int
	Node, Created, Kind string
	ReviewThreads       []string
}

func closedOrgConnection(parent map[string]any, name string) ([]any, bool) {
	c := historyMap(parent[name])
	total, ok := historyInt(c["totalCount"])
	rows, listed := c["nodes"].([]any)
	more, paged := historyMap(c["pageInfo"])["hasNextPage"].(bool)
	if !ok || !listed || !paged || more || total != len(rows) {
		return nil, false
	}
	seen := make(map[string]bool, len(rows))
	for _, raw := range rows {
		node := historyString(historyMap(raw)["id"])
		if node == "" || seen[node] {
			return nil, false
		}
		seen[node] = true
	}
	return rows, true
}
func QualifyRetainedOrgParent(raw []byte, r OrgRepository, expected int) (RetainedOrgParent, bool) {
	var ret RetainedOrgParent
	var wrapped map[string]any
	if decodeJSON(bytes.NewReader(raw), &wrapped) != nil {
		return ret, false
	}
	n := historyMap(wrapped["_graphql"])
	repo := historyMap(n["repository"])
	id := historyString(n["id"])
	num, ok := historyInt(n["number"])
	kind := historyString(n["__typename"])
	created, e := time.Parse(time.RFC3339Nano, historyString(n["createdAt"]))
	if e != nil || !ok || num != expected || !orgNodeID.MatchString(id) || wrapped["node_id"] != id || wrapped["_gitcrawl_source"] != "graphql" || !matchesOrgRepository(r, repo) || (kind != "Issue" && kind != "PullRequest") {
		return ret, false
	}
	ret = RetainedOrgParent{Number: num, Node: id, Created: created.UTC().Format(time.RFC3339Nano), Kind: "issue"}
	for _, key := range []string{"labels", "assignees", "comments"} {
		rows, ok := closedOrgConnection(n, key)
		if !ok {
			return ret, false
		}
		if key == "comments" {
			ret.Comments = len(rows)
		}
	}
	if kind == "Issue" {
		return ret, true
	}
	ret.Kind = "pull_request"
	inline := map[string]bool{}
	for _, name := range []string{"reviews", "reviewThreads"} {
		parents, ok := closedOrgConnection(n, name)
		if !ok {
			return ret, false
		}
		if name == "reviews" {
			ret.Comments += len(parents)
		}
		for _, value := range parents {
			parent := historyMap(value)
			children, ok := closedOrgConnection(parent, "comments")
			if !ok {
				return ret, false
			}
			for _, child := range children {
				inline[historyString(historyMap(child)["id"])] = true
			}
			if name == "reviewThreads" {
				ret.ReviewThreads = append(ret.ReviewThreads, historyString(parent["id"]))
			}
		}
	}
	ret.Comments += len(inline)
	return ret, true
}
func RetainedOrgPullMatches(raw []byte, expected RetainedOrgParent) bool {
	var p map[string]any
	if decodeJSON(bytes.NewReader(raw), &p) != nil {
		return false
	}
	n, ok := historyInt(p["number"])
	return ok && n == expected.Number && p["node_id"] == expected.Node && fmt.Sprint(p["_gitcrawl_source"]) == "graphql"
}
func RetainedOrgHydrationMatches(raw []byte, expected RetainedOrgParent, at string) bool {
	var h map[string]any
	if decodeJSON(bytes.NewReader(raw), &h) != nil {
		return false
	}
	p := historyMap(h["pull"])
	n, ok := historyInt(p["number"])
	rows, listed := h["review_threads"].([]any)
	if !ok || n != expected.Number || p["node_id"] != expected.Node || h["review_threads_fetched_at"] != at {
		return false
	}
	if !listed && h["review_threads"] == nil && len(expected.ReviewThreads) == 0 {
		return true
	}
	if !listed || len(rows) != len(expected.ReviewThreads) {
		return false
	}
	have := map[string]bool{}
	for _, v := range rows {
		have[historyString(historyMap(v)["id"])] = true
	}
	for _, id := range expected.ReviewThreads {
		if !have[id] {
			return false
		}
	}
	return true
}
