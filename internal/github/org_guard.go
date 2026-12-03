package github

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
)

// WithOrgRepository pins each content response to the public repository admitted
// by installation discovery. A missing or contradictory provider field denies it.
func WithOrgRepository(ctx context.Context, r OrgRepository) context.Context {
	return context.WithValue(ctx, orgRepositoryKey{}, r)
}

type orgRepositoryKey struct{}

func orgRepository(ctx context.Context) (OrgRepository, bool) {
	r, ok := ctx.Value(orgRepositoryKey{}).(OrgRepository)
	return r, ok
}

const orgRepositoryFields = `id databaseId nameWithOwner isPrivate visibility`

func isGraphPublic(r map[string]any) bool {
	private, ok := r["isPrivate"].(bool)
	return ok && !private && r["visibility"] == "PUBLIC"
}

func matchesOrgRepository(want OrgRepository, r map[string]any) bool {
	id, ok := historyInt(r["databaseId"])
	return ok && int64(id) == want.ID && r["id"] == want.NodeID && r["nameWithOwner"] == want.FullName && isGraphPublic(r)
}

// A PR head can belong to a different, private fork (or be deleted). Retain
// no repository, branch name or OID from such a side, even in raw evidence.
func guardOrgHistoryItem(want OrgRepository, node map[string]any) error {
	if !matchesOrgRepository(want, historyMap(node["repository"])) {
		return errOrgIdentity
	}
	if node["__typename"] == "PullRequest" {
		if !matchesOrgRepository(want, historyMap(node["baseRepository"])) {
			return errOrgIdentity
		}
		head := historyMap(node["headRepository"])
		id, _ := historyInt(head["databaseId"])
		ref := OrgRepository{ID: int64(id), NodeID: historyString(head["id"]), FullName: historyString(head["nameWithOwner"])}
		overlaps := ref.ID == want.ID || ref.NodeID == want.NodeID || strings.EqualFold(ref.FullName, want.FullName)
		if !isGraphPublic(head) || !ref.valid() || (overlaps && ref != want) {
			delete(node, "headRepository")
			delete(node, "headRefName")
			delete(node, "headRefOid")
		}
	}
	return nil
}

// Check the repository through the requested node itself, not through a
// separate repository root: a transferred issue can retain its global node ID.
func orgHydrationScope(typ string) (string, bool) {
	switch typ {
	case "Issue", "PullRequest":
		return `repository { ` + orgRepositoryFields + ` } `, false
	case "PullRequestReview", "PullRequestReviewThread":
		return `pullRequest { repository { ` + orgRepositoryFields + ` } } `, true
	}
	return "", false
}

// The ordinary decoder accepts duplicate fields using the last value. Never
// resolve conflicting repository or visibility evidence that way. Validate the
// response before its first map/struct decode; reject trailing JSON as well.
func decodeOrgGraphQLEnvelope(reader io.Reader, out *graphqlResponseEnvelope) error {
	d := json.NewDecoder(reader)
	var raw json.RawMessage
	if err := d.Decode(&raw); err != nil {
		return errOrgIdentity
	}
	if d.Decode(&struct{}{}) != io.EOF {
		return errOrgIdentity
	}
	tokens := json.NewDecoder(bytes.NewReader(raw))
	tokens.UseNumber()
	var walk func(int) bool
	walk = func(depth int) bool {
		if depth > 64 {
			return false
		}
		tok, e := tokens.Token()
		if e != nil {
			return false
		}
		switch tok {
		case json.Delim('{'):
			seen := map[string]bool{}
			for tokens.More() {
				k, e := tokens.Token()
				key, ok := k.(string)
				if e != nil || !ok || seen[key] || !walk(depth+1) {
					return false
				}
				seen[key] = true
			}
			_, e = tokens.Token()
		case json.Delim('['):
			for tokens.More() {
				if !walk(depth + 1) {
					return false
				}
			}
			_, e = tokens.Token()
		}
		return e == nil
	}
	if !walk(0) {
		return errOrgIdentity
	}
	fields, err := orgObject(raw)
	if err != nil {
		return errOrgIdentity
	}
	out.Data = fields["data"]
	if rawErrors := fields["errors"]; rawErrors != nil {
		if err := decodeJSON(bytes.NewReader(rawErrors), &out.Errors); err != nil {
			return errOrgIdentity
		}
	}
	return nil
}

// Strip viewer-only drafts after validating all counts/continuations but before
// projecting raw or normalized content. These hydrated nodes are response-local.
func orgSubmittedReviews(node map[string]any) error {
	filter := func(conn map[string]any, keep func(map[string]any) (bool, error)) error {
		rows, ok := conn["nodes"].([]any)
		if !ok {
			return errOrgIdentity
		}
		out := make([]any, 0, len(rows))
		for _, row := range rows {
			include, err := keep(historyMap(row))
			if err != nil {
				return err
			}
			if include {
				out = append(out, row)
			}
		}
		if len(out) != len(rows) {
			conn["nodes"], conn["totalCount"] = out, len(out)
			conn["pageInfo"] = map[string]any{"hasNextPage": false, "endCursor": nil}
		}
		return nil
	}
	comments := func(parent map[string]any) error {
		return filter(historyMap(parent["comments"]), func(c map[string]any) (bool, error) {
			switch c["state"] {
			case "SUBMITTED":
				return true, nil
			case "PENDING":
				return false, nil
			}
			return false, errOrgIdentity
		})
	}
	if reviews, ok := node["reviews"]; ok {
		if err := filter(historyMap(reviews), func(r map[string]any) (bool, error) {
			switch r["state"] {
			case "PENDING":
				return false, nil
			case "APPROVED", "CHANGES_REQUESTED", "COMMENTED", "DISMISSED":
				return true, comments(r)
			}
			return false, errOrgIdentity
		}); err != nil {
			return err
		}
	}
	return filter(historyMap(node["reviewThreads"]), func(t map[string]any) (bool, error) {
		before := len(historyNodes(t, "comments"))
		if err := comments(t); err != nil {
			return false, err
		}
		return before == 0 || len(historyNodes(t, "comments")) != 0, nil
	})
}

// A rejected pre-filter node can still include private drafts, their provider IDs,
// and body hashes. Keep the stage/cause without the structural node evidence.
func orgSafeHistoryFailure(scoped bool, stage string, number int, data any, cause error) error {
	if scoped {
		data = nil
	}
	return historyFailure(stage, number, data, cause)
}
