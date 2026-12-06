package github

import (
	"context"
	"errors"
	"strings"
	"time"
)

type OrgFrontierMember struct {
	Number  int    `json:"number"`
	Node    string `json:"node"`
	Created string `json:"created"`
}
type OrgFrontierPage struct {
	Members []OrgFrontierMember
	Total   int
	After   string
	More    bool
}

// A public, explicitly scoped provider identity traversal. The cutoff is an
// inclusive source creation timestamp. A later transfer carrying an old
// timestamp remains a membership change and is detected by comparing passes.
func (c *Client) OrgHistoryFrontierPage(ctx context.Context, r OrgRepository, kind, after string, cutoff time.Time) (OrgFrontierPage, error) {
	var p OrgFrontierPage
	bound, orgID, ok := OrgHistoryPin(ctx)
	owner, slug, found := strings.Cut(r.FullName, "/")
	if !ok || bound != r || orgID <= 0 || !found || cutoff.IsZero() || kind != "issues" && kind != "pullRequests" || len(after) > 4096 {
		return p, errOrgIdentity
	}
	var cursor any
	if after != "" {
		cursor = after
	}
	var receipt *orgQuotaAttempt
	h := historySession{client: c, remaining: 20000, receipt: &receipt}
	data, e := h.request(ctx, `query($id:ID!,$after:String){rateLimit{cost remaining limit used resetAt} repository:node(id:$id){__typename ... on Repository{databaseId id nameWithOwner isPrivate visibility owner{__typename login ... on Organization{databaseId}} `+kind+`(first:100,after:$after,orderBy:{field:CREATED_AT,direction:ASC}){totalCount pageInfo{hasNextPage endCursor} nodes{id number createdAt}}}}}`, map[string]any{"id": r.NodeID, "after": cursor}, 1)
	if e != nil {
		return p, e
	}
	repo := historyMap(data["repository"])
	org := historyMap(repo["owner"])
	oid, yes := historyInt(org["databaseId"])
	if slug == "" || repo["__typename"] != "Repository" || !matchesOrgRepository(r, repo) || org["__typename"] != "Organization" || org["login"] != owner || !yes || int64(oid) != orgID {
		return p, errOrgIdentity
	}
	conn := historyMap(repo[kind])
	p.Total, ok = historyInt(conn["totalCount"])
	if !ok || p.Total < 0 {
		return p, errors.New("missing history cohort provider count")
	}
	page := historyMap(conn["pageInfo"])
	p.More, ok = page["hasNextPage"].(bool)
	vals, list := conn["nodes"].([]any)
	p.After = historyString(page["endCursor"])
	if !ok || !list || len(vals) > 100 || len(vals) > p.Total || after == "" && !p.More && len(vals) != p.Total || p.More && (len(vals) == 0 || p.After == "" || p.After == after || len(p.After) > 4096) {
		return p, errors.New("incomplete history cohort provider page")
	}
	var previous time.Time
	seen := map[int]bool{}
	nodes := map[string]bool{}
	for _, v := range vals {
		x := historyMap(v)
		n, yes := historyInt(x["number"])
		id := historyString(x["id"])
		at, err := time.Parse(time.RFC3339Nano, historyString(x["createdAt"]))
		if !yes || n <= 0 || !orgNodeID.MatchString(id) || err != nil || !previous.IsZero() && at.Before(previous) || seen[n] || nodes[id] {
			return p, errors.New("inconsistent history cohort item")
		}
		previous = at
		seen[n] = true
		nodes[id] = true
		// All raw identities are counted to the provider terminal page. The
		// acknowledged creation cutoff is applied when staging the fixed set.
		p.Members = append(p.Members, OrgFrontierMember{n, id, at.UTC().Format(time.RFC3339Nano)})
	}
	if len(p.Members) > 0 {
		receipt.offer(ctx)
	}
	return p, nil
}
