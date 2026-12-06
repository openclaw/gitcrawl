package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// AnalyticsNodesError identifies node-scoped rejections without provider prose.
type AnalyticsNodesError struct{ IDs []string }

func (*AnalyticsNodesError) Error() string { return "actor evidence rejected for requested nodes" }

// AnalyticsNodes reads public provider evidence for the requested native node IDs.
func (c *Client) AnalyticsNodes(ctx context.Context, ids []string, profiles bool) (result []map[string]any, resultErr error) {
	bound, finish, coordErr := enterFiniteProvider(ctx, "graphql")
	if coordErr != nil {
		return nil, coordErr
	}
	ctx = bound
	defer func() { noteFiniteProviderStop(ctx, resultErr); finish() }()
	c.DiscardOrgContent()
	admit, orgWatch := ctx.Value(orgActorsKey{}).(func(string, string) bool)
	if _, scoped := orgRepository(ctx); scoped && !orgWatch {
		return nil, fmt.Errorf("unscoped actor queries are unavailable for organization ingestion")
	}
	if orgWatch {
		seen := map[string]bool{}
		for _, id := range ids {
			if !orgNodeID.MatchString(id) || seen[id] {
				return nil, errOrgIdentity
			}
			seen[id] = true
		}
	}
	fields := actorSourceFields(orgWatch)
	if profiles {
		fields = `... on Actor {login url} ... on User {name bio createdAt} ... on Bot {createdAt} ... on Mannequin {createdAt}`
	}
	payload, e := json.Marshal(graphqlEnvelope{Query: `query($ids:[ID!]!){rateLimit{cost remaining limit used resetAt} nodes(ids:$ids){id __typename ` + fields + `}}`, Variables: map[string]any{"ids": ids}})
	if e != nil {
		return nil, e
	}
	var envelope graphqlResponseEnvelope
	var orgHeaders http.Header
	resp, err := c.do(ctx, http.MethodPost, c.graphQLURL, bytes.NewReader(payload), nil)
	if err != nil {
		if orgWatch {
			return nil, orgActorRequestError(err)
		}
		return nil, err
	}
	defer finishFiniteResponse(resp.Request)
	defer resp.Body.Close()
	if orgWatch {
		// Check the original bytes, before any lossy struct/map decode.
		orgHeaders = orgSchedulingHeaders(resp.Header)
		if err = decodeOrgGraphQLEnvelope(http.MaxBytesReader(nil, resp.Body, 8<<20), &envelope); err != nil {
			return nil, err
		}
	} else if err = decodeJSON(resp.Body, &envelope); err != nil {
		return nil, fmt.Errorf("decode github response: %w", err)
	}
	orgQuotaResponse(resp, envelope.Data)
	// A global throttle takes precedence over every node-scoped rejection:
	// splitting and retrying healthy peers would still spend the same quota.
	if orgWatch {
		for _, failure := range envelope.Errors {
			if failure.Type == "RATE_LIMITED" {
				return nil, orgGraphQLThrottle(orgHeaders)
			}
		}
	}
	unavailable := map[int]bool{}
	var rejected []string
	for _, failure := range envelope.Errors {
		if len(failure.Path) < 2 || failure.Path[0] != "nodes" {
			return nil, fmt.Errorf("actor evidence GraphQL response rejected")
		}
		index, ok := historyInt(failure.Path[1])
		if !ok || index < 0 || index >= len(ids) {
			return nil, fmt.Errorf("actor evidence GraphQL response rejected")
		}
		if orgWatch && profiles && failure.Type == "NOT_FOUND" && len(failure.Path) == 2 {
			unavailable[index] = true
		} else if failure.Type != "NOT_FOUND" || orgWatch {
			rejected = append(rejected, ids[index])
		}
	}
	if len(rejected) > 0 {
		return nil, &AnalyticsNodesError{IDs: rejected}
	}

	var data map[string]any
	if e = json.Unmarshal(envelope.Data, &data); e != nil {
		return nil, e
	}

	nodes, ok := data["nodes"].([]any)
	if !ok || len(nodes) != len(ids) {
		return nil, fmt.Errorf("incomplete actor identity response")
	}
	out := make([]map[string]any, 0, len(ids))
	for i, v := range nodes {
		n, ok := v.(map[string]any)
		if orgWatch {
			var projected map[string]any
			switch {
			case unavailable[i] && v == nil:
				projected = map[string]any{"id": ids[i], "__typename": "Unavailable", "unavailable": true}
			case !unavailable[i] && ok && n["id"] == ids[i]:
				if profiles {
					projected = orgActorProfile(n)
				} else {
					projected = orgActorSource(n, admit)
				}
			}
			if projected == nil {
				rejected = append(rejected, ids[i])
			} else {
				out = append(out, projected)
			}
			continue
		}
		if !ok {
			n = map[string]any{"id": ids[i], "__typename": "Unavailable", "unavailable": true}
		}
		if n["id"] != ids[i] {
			return nil, fmt.Errorf("actor node identity mismatch")
		}
		out = append(out, n)
	}
	if len(rejected) > 0 {
		return nil, &AnalyticsNodesError{IDs: rejected}
	}
	return out, nil
}

type UpdatedPage struct {
	Numbers []int
	Cursor  string
	More    bool
	Total   int
	Oldest  time.Time
}

// AnalyticsRateLimit reads the same GraphQL balance charged by history queries.
// REST resource counters can differ and must not admit recovery on that basis.
func (c *Client) AnalyticsRateLimit(ctx context.Context) (effective, observed RateLimitSnapshot, err error) {
	c.DiscardOrgContent()
	// Reuse the same credential-bound reserve state without changing ordinary
	// content clients' existing transport policy.
	quotaClient := *c
	quotaClient.graphQLQuotaGuard = true
	h := historySession{client: &quotaClient, remaining: 20000}
	// Actor batches have no single repository binding. Use the fail-closed
	// organization decoder on their nested quota-only query, which neither
	// requests nor admits a repository. This preserves typed RATE_LIMITED
	// without forwarding error prose or partial data.
	if _, actors := ctx.Value(orgActorsKey{}).(func(string, string) bool); actors {
		ctx = WithOrgRepository(ctx, OrgRepository{})
	}
	data, err := h.quota(ctx)
	if err != nil {
		return RateLimitSnapshot{}, RateLimitSnapshot{}, err
	}
	rate := historyMap(data["rateLimit"])
	limit, ok := historyInt(rate["limit"])
	if !ok || limit <= 0 {
		return RateLimitSnapshot{}, RateLimitSnapshot{}, fmt.Errorf("GraphQL quota limit unavailable")
	}
	remaining, _ := historyInt(rate["remaining"])
	reset, _ := time.Parse(time.RFC3339, historyString(rate["resetAt"]))
	observed = RateLimitSnapshot{Resource: "graphql", Limit: limit, Remaining: remaining, ResetAt: reset}
	return c.reserve.observeGraphQL(observed, time.Now()), observed, nil
}

func (c *Client) UpdatedNumbers(ctx context.Context, owner, repo, kind, after string, since time.Time) (UpdatedPage, error) {
	c.DiscardOrgContent()
	if kind != "issues" && kind != "pullRequests" {
		return UpdatedPage{}, fmt.Errorf("invalid discovery kind")
	}
	var receipt *orgQuotaAttempt
	h := historySession{client: c, remaining: 20000, receipt: &receipt}
	var cursor any
	if after != "" {
		cursor = after
	}
	want, scoped := orgRepository(ctx)
	fields := ""
	if scoped {
		if !want.valid() || want.FullName != owner+"/"+repo {
			return UpdatedPage{}, errOrgIdentity
		}
		fields = orgRepositoryFields + " "
	}
	data, e := h.request(ctx, `query($owner:String!,$repo:String!,$after:String){rateLimit{cost remaining limit used resetAt} repository(owner:$owner,name:$repo){`+fields+kind+`(first:100,after:$after,orderBy:{field:UPDATED_AT,direction:DESC}){totalCount pageInfo{hasNextPage endCursor} nodes{number updatedAt}}}}`, map[string]any{"owner": owner, "repo": repo, "after": cursor}, 1)
	if e != nil {
		return UpdatedPage{}, e
	}
	repository := historyMap(data["repository"])
	if scoped && !matchesOrgRepository(want, repository) {
		return UpdatedPage{}, errOrgIdentity
	}
	r := historyMap(repository[kind])
	p := UpdatedPage{}
	var valid bool
	p.Total, valid = historyInt(r["totalCount"])
	if !valid || p.Total < 0 {
		return p, historyFailure("discovery_validation", 0, r, fmt.Errorf("missing update-discovery count"))
	}
	info := historyMap(r["pageInfo"])
	var hasPageFlag bool
	p.More, hasPageFlag = info["hasNextPage"].(bool)
	nodes, hasNodes := r["nodes"].([]any)
	// totalCount covers the whole connection. A resumed final page can become
	// empty after deletion/reordering; it must not pin its cursor forever.
	if !hasPageFlag || !hasNodes || (after == "" && ((!p.More && len(nodes) != p.Total) || (len(nodes) == 0 && p.Total > 0))) || len(nodes) > p.Total {
		return p, historyFailure("discovery_validation", 0, r, fmt.Errorf("incomplete update-discovery page"))
	}
	p.Cursor = historyString(info["endCursor"])
	seen := make(map[int]bool, len(nodes))
	for _, raw := range nodes {
		n := historyMap(raw)
		number, ok := historyInt(n["number"])
		at, e := time.Parse(time.RFC3339Nano, historyString(n["updatedAt"]))
		if !ok || number < 1 || e != nil || seen[number] {
			return p, historyFailure("discovery_validation", 0, r, fmt.Errorf("invalid update-discovery evidence"))
		}
		seen[number] = true
		if !at.Before(since) {
			p.Numbers = append(p.Numbers, number)
		}
		if p.Oldest.IsZero() || at.Before(p.Oldest) {
			p.Oldest = at
		}
	}
	if p.More && (p.Cursor == "" || p.Cursor == after || p.Oldest.IsZero()) {
		return p, historyFailure("discovery_validation", 0, r, fmt.Errorf("update cursor did not advance"))
	}
	if scoped && len(p.Numbers) > 0 {
		receipt.offer(ctx)
	}
	return p, nil
}
