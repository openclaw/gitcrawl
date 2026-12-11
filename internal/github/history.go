package github

// The history API batches complete conversations through GraphQL. The maps
// consumed by syncer are explicit projections; _graphql retains the unmodified
// provider object excluding the authenticated user's unsubmitted review drafts, and
// _gitcrawl_source identifies its transport. No REST fallback.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"strconv"
	"strings"
	"time"
)

type HistoryItem struct {
	Thread, Pull                                     map[string]any
	Comments, Reviews, ReviewComments, ReviewThreads []map[string]any
}
type HistoryBatch struct {
	Repository map[string]any
	Items      []HistoryItem
}

const historyActor = `author { login __typename url ... on Node { id } }`
const historyComment = `id __typename fullDatabaseId body ` + historyActor + ` authorAssociation createdAt updatedAt publishedAt url isMinimized minimizedReason`
const historyInline = historyComment + ` path diffHunk line startLine originalLine originalStartLine position originalPosition state subjectType outdated commit { oid } originalCommit { oid } replyTo { id fullDatabaseId } pullRequestReview { id fullDatabaseId }`

var historyReview = historyComment + ` state submittedAt commit { oid } ` + historyConnection("comments", historyInline, "")
var historyReviewThread = `id __typename path line startLine isResolved isOutdated viewerCanResolve viewerCanUnresolve viewerCanReply ` + historyConnection("comments", historyInline, "")

func historyItemFields(repoFields string) (string, string) {
	historyCommon := `id __typename fullDatabaseId number title body ` + historyActor + ` authorAssociation createdAt updatedAt closedAt url state locked activeLockReason repository { ` + repoFields + ` } milestone { number title state dueOn createdAt updatedAt url } ` + historyConnection("labels", `id name color description`, "") + " " + historyConnection("assignees", `id login __typename url`, "") + " " + historyConnection("comments", historyComment, "")
	historyIssue := historyCommon + ` stateReason`
	historyPull := historyCommon + ` isDraft merged mergedAt mergedBy { login __typename url } mergeCommit { oid } mergeable mergeStateStatus maintainerCanModify additions deletions changedFiles headRefName headRefOid baseRefName baseRefOid headRepository { ` + repoFields + ` } baseRepository { ` + repoFields + ` } commits { totalCount } ` + historyConnection("reviews", historyReview, "") + " " + historyConnection("reviewThreads", historyReviewThread, "")

	return historyIssue, historyPull
}

func historyConnection(name, fields, after string) string {
	size := "20"
	if after != "" && name != "reviews" && name != "reviewThreads" {
		size = "100"
	}
	return name + `(first:` + size + after + `) { totalCount pageInfo { hasNextPage endCursor } nodes { ` + fields + ` } }`
}

type historySession struct {
	client     *Client
	receipt    **orgQuotaAttempt // only the owner of a productive operation opts in
	reporter   Reporter
	calls      int
	remaining  int
	retrySleep func(context.Context, time.Duration) error
}

func (h *historySession) quota(ctx context.Context) (map[string]any, error) {
	return h.request(context.WithValue(ctx, graphQLQuotaProbeKey{}, true), `query { rateLimit {cost remaining limit used resetAt} }`, nil, 1)
}

func (h *historySession) request(ctx context.Context, query string, variables map[string]any, estimate int) (map[string]any, error) {
	for attempt := 0; ; attempt++ {
		data, err := h.requestOnce(ctx, query, variables, estimate)
		if err == nil {
			return data, nil
		}
		// The expansion scheduler owns provider-directed delays. Return the
		// original response before a retry can sleep or replace its deadline.
		var response *RequestError
		if h.client.orgExpansion && errors.As(err, &response) && response.Headers.Get("Retry-After") != "" {
			return nil, err
		}
		if attempt >= 2 || ctx.Err() != nil || !transientHistoryError(err) {
			return nil, err
		}
		// An unanswered attempt may have consumed points. Do not let a retry
		// refund that spending, even if the next provider receipt is higher.
		h.remaining -= estimate
		wait := time.Second << attempt
		if errors.As(err, &response) {
			if providerWait, ok := retryAfterWait(response.Headers.Get("Retry-After")); ok {
				wait = max(wait, providerWait)
			}
		}
		h.reporter.Printf("[github] transient retry wait=%s", wait)
		sleep := h.retrySleep
		if sleep == nil {
			sleep = sleepHistoryRetry
		}
		if err := sleep(ctx, wait); err != nil {
			return nil, err
		}
	}
}

func transientHistoryError(err error) bool {
	var response *RequestError
	if errors.As(err, &response) {
		switch response.Status {
		case 500, 502, 503, 504:
			return true
		}
		return false
	}
	var transport net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		(errors.As(err, &transport) && (transport.Timeout() || transport.Temporary()))
}

func sleepHistoryRetry(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (h *historySession) requestOnce(ctx context.Context, query string, variables map[string]any, estimate int) (map[string]any, error) {
	if h.calls >= 1000 {
		return nil, requestFailureAt("graphql_response", "pagination_budget", fmt.Errorf("GraphQL history pagination budget exceeded"))
	}
	reserve := 500
	if h.client.reserve != nil {
		reserve = max(reserve, h.client.reserve.reserve)
	}
	// Retain the configured floor against actual GraphQL responses as well as
	// the existing REST quota guard, including every pagination request.
	if h.remaining < reserve+estimate {
		return nil, fmt.Errorf("GraphQL history quota reserve reached: %w", &RateLimitReserveError{RateLimit: RateLimitSnapshot{Resource: "graphql", Remaining: h.remaining}, Reserve: reserve})
	}
	h.calls++
	// An unanswered request is charged conservatively by external supervisors.
	h.reporter.Printf("[github] graphql budget %d %d", h.calls, estimate)
	var data map[string]any
	started := time.Now()
	err := h.client.doGraphQLRequest(context.WithValue(ctx, graphQLRequestEstimateKey{}, estimate), query, variables, h.reporter, &data, graphQLRequestOptions{receipt: h.receipt})
	h.reporter.Printf("[github] graphql timing %d %d", h.calls, time.Since(started).Milliseconds())
	if err != nil {
		return nil, err
	}
	rate := historyMap(data["rateLimit"])
	cost, ok := historyInt(rate["cost"])
	if !ok || cost < 0 {
		return nil, requestFailureAt("graphql_response", "quota_cost_missing", fmt.Errorf("GraphQL history missing cost"))
	}
	remaining, ok := historyInt(rate["remaining"])
	if !ok || remaining < 0 {
		return nil, requestFailureAt("graphql_response", "quota_remaining_missing", fmt.Errorf("GraphQL history missing remaining quota"))
	}
	reset, err := time.Parse(time.RFC3339, historyString(rate["resetAt"]))
	if err != nil {
		return nil, requestFailureAt("graphql_response", "quota_reset_invalid", fmt.Errorf("GraphQL history invalid reset"))
	}
	effective := h.client.reserve.observeGraphQL(RateLimitSnapshot{Resource: "graphql", Remaining: remaining, ResetAt: reset}, time.Now())
	h.remaining = min(h.remaining-cost, effective.Remaining)
	h.reporter.Printf("[github] graphql quota provider_remaining %d provider_reset %d effective_remaining %d effective_reset %d", remaining, reset.Unix(), h.remaining, effective.ResetAt.Unix())
	h.reporter.Printf("[github] graphql cost %d %d remaining %d reset %d", h.calls, cost, remaining, reset.Unix())
	return data, nil
}

// FetchGraphQLHistory supports exact selections and the conversation/metadata
// profile only. Full code/check hydration intentionally remains a separate mode.
func (c *Client) FetchGraphQLHistory(ctx context.Context, owner, repo string, numbers []int, reporter Reporter) (result HistoryBatch, err error) {
	c.DiscardOrgContent()
	want, scoped := orgRepository(ctx)
	if scoped {
		defer func() { ReportOrgDenial(ctx, err) }()
		if !want.valid() || want.FullName != owner+"/"+repo {
			return HistoryBatch{}, errOrgIdentity
		}
		// Never return a partially admitted batch on a later page's failure.
		defer func() {
			if err != nil {
				result = HistoryBatch{}
			}
		}()
	}
	if len(numbers) == 0 || len(numbers) > 100 {
		return result, fmt.Errorf("GraphQL history requires 1..100 numbers")
	}
	h := historySession{client: c, reporter: reporter, remaining: 20000}
	if _, err := h.request(context.WithValue(ctx, orgQuotaOnlyKey{}, true), `query { rateLimit { cost remaining limit used resetAt } }`, nil, 1); err != nil {
		return result, err
	}
	var receipt *orgQuotaAttempt
	h.receipt = &receipt // never capture the standalone history quota read above
	itemRepoFields, visibility := "nameWithOwner", ""
	if scoped {
		itemRepoFields, visibility = orgRepositoryFields, " visibility"
	}
	historyIssue, historyPull := historyItemFields(itemRepoFields)
	for offset := 0; offset < len(numbers); offset += 25 {
		selected := numbers[offset:min(offset+25, len(numbers))]
		var fields strings.Builder
		for i, n := range selected {
			if n <= 0 {
				return result, fmt.Errorf("invalid history number")
			}
			fmt.Fprintf(&fields, "n%d: issueOrPullRequest(number:%d) { ... on Issue { %s } ... on PullRequest { %s } }\n", i, n, historyIssue, historyPull)
		}
		query := `query($owner:String!,$repo:String!){ repository(owner:$owner,name:$repo){ id databaseId nameWithOwner url description isPrivate` + visibility + ` createdAt updatedAt defaultBranchRef{name} ` + fields.String() + ` } rateLimit{cost remaining limit used resetAt}}`
		data, err := h.request(ctx, query, map[string]any{"owner": owner, "repo": repo}, 16)
		if err != nil {
			return result, err
		}
		r := historyMap(data["repository"])
		if scoped && !matchesOrgRepository(want, r) {
			return HistoryBatch{}, errOrgIdentity
		}
		if !strings.EqualFold(historyString(r["nameWithOwner"]), owner+"/"+repo) {
			return result, fmt.Errorf("GraphQL history repository identity mismatch")
		}
		if result.Repository == nil {
			raw := map[string]any{}
			for k, v := range r {
				if scoped {
					switch k {
					case "id", "databaseId", "nameWithOwner", "url", "description", "isPrivate", "visibility", "createdAt", "updatedAt", "defaultBranchRef":
						raw[k] = v
					}
				} else if !strings.HasPrefix(k, "n") || k == "nameWithOwner" {
					raw[k] = v
				}
			}
			result.Repository = map[string]any{"id": r["databaseId"], "node_id": r["id"], "full_name": r["nameWithOwner"], "html_url": r["url"], "private": r["isPrivate"], "description": r["description"], "_gitcrawl_source": "graphql", "_graphql": raw}
			if scoped {
				result.Repository["visibility"] = "public"
			}
		}
		for i, n := range selected {
			alias := fmt.Sprintf("n%d", i)
			node := historyMap(r[alias])
			if scoped {
				if err := orgMissingItem(r, alias, n); err != nil {
					return HistoryBatch{}, err
				}
				if err := guardOrgHistoryItem(want, node); err != nil {
					return HistoryBatch{}, err
				}
			}
			got, _ := historyInt(node["number"])
			if got != n || !strings.EqualFold(historyString(historyMap(node["repository"])["nameWithOwner"]), owner+"/"+repo) || historyString(node["id"]) == "" {
				return result, historyFailure("identity", n, node, fmt.Errorf("GraphQL history item #%d unavailable or moved", n))
			}
			if err := h.hydrate(ctx, node); err != nil {
				return result, historyFailure("validation", n, node, fmt.Errorf("GraphQL history #%d: %w", n, err))
			}
			item, err := historyItem(node)
			if err != nil {
				return result, err
			}
			result.Items = append(result.Items, item)
		}
	}
	if scoped && len(result.Items) == len(numbers) {
		receipt.offer(ctx)
	}
	return result, nil
}

func historyFields(typ, key string) (string, error) {
	switch {
	case (typ == "Issue" || typ == "PullRequest") && key == "comments":
		return historyComment, nil
	case (typ == "Issue" || typ == "PullRequest") && key == "labels":
		return `id name color description`, nil
	case (typ == "Issue" || typ == "PullRequest") && key == "assignees":
		return `id login __typename url`, nil
	case typ == "PullRequest" && key == "reviews":
		return historyReview, nil
	case typ == "PullRequest" && key == "reviewThreads":
		return historyReviewThread, nil
	case (typ == "PullRequestReview" || typ == "PullRequestReviewThread") && key == "comments":
		return historyInline, nil
	}
	return "", fmt.Errorf("unsupported history connection %s.%s", typ, key)
}

func (h *historySession) hydrate(ctx context.Context, node map[string]any) error {
	typ := historyString(node["__typename"])
	if typ == "PullRequestReviewThread" {
		for _, field := range []string{"isResolved", "isOutdated", "viewerCanResolve", "viewerCanUnresolve", "viewerCanReply"} {
			if _, ok := node[field].(bool); !ok {
				return fmt.Errorf("missing or invalid review-thread %s", field)
			}
		}
	}
	var required []string
	switch typ {
	case "Issue":
		required = []string{"labels", "assignees", "comments"}
	case "PullRequest":
		required = []string{"labels", "assignees", "comments", "reviews", "reviewThreads"}
	case "PullRequestReview", "PullRequestReviewThread":
		required = []string{"comments"}
	}
	for _, key := range required {
		if historyMap(node[key]) == nil {
			return fmt.Errorf("missing history %s", key)
		}
	}
	if typ == "Issue" || typ == "PullRequest" || typ == "PullRequestReview" || typ == "IssueComment" || typ == "PullRequestReviewComment" {
		if node["fullDatabaseId"] == nil || historyString(node["id"]) == "" {
			return fmt.Errorf("missing provider identity")
		}
	}
	return h.hydrateConnections(ctx, node)
}

func (h *historySession) hydrateConnections(ctx context.Context, node map[string]any) error {
	typ := historyString(node["__typename"])
	for _, key := range []string{"labels", "assignees", "comments", "reviews", "reviewThreads"} {
		connection, exists := node[key]
		if !exists {
			continue
		}
		conn := historyMap(connection)
		if conn == nil {
			return requestFailureAt("pagination_"+key, "connection_shape", fmt.Errorf("missing %s connection", key))
		}
		total, ok := historyInt(conn["totalCount"])
		if !ok || total < 0 {
			return fmt.Errorf("invalid history %s count", key)
		}
		fields, err := historyFields(typ, key)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for {
			page := historyMap(conn["pageInfo"])
			next, ok := page["hasNextPage"].(bool)
			if !ok {
				return requestFailureAt("pagination_"+key, "connection_shape", fmt.Errorf("missing %s pageInfo", key))
			}
			if !next {
				break
			}
			cursor := historyString(page["endCursor"])
			if cursor == "" || seen[cursor] {
				return requestFailureAt("pagination_"+key, "connection_cursor", fmt.Errorf("nonadvancing %s cursor", key))
			}
			seen[cursor] = true
			want, scoped := orgRepository(ctx)
			scopeFields, viaPull := "", false
			if scoped {
				scopeFields, viaPull = orgHydrationScope(typ)
				if scopeFields == "" {
					return errOrgIdentity
				}
			}
			q := `query($id:ID!,$after:String!){node(id:$id){id ... on ` + typ + `{` + scopeFields + historyConnection(key, fields, `,after:$after`) + `}} rateLimit{cost remaining limit used resetAt}}`
			data, err := h.request(ctx, q, map[string]any{"id": node["id"], "after": cursor}, 2)
			if err != nil {
				return requestFailureAt("pagination_"+key, "", err)
			}
			parent := historyMap(data["node"])
			if scoped {
				if e := orgMissingItem(data, "node", 0); e != nil {
					return e
				}
				scopedParent := parent
				if viaPull {
					scopedParent = historyMap(parent["pullRequest"])
				}
				if !matchesOrgRepository(want, historyMap(scopedParent["repository"])) {
					return errOrgIdentity
				}
			}
			if parent["id"] != node["id"] {
				return requestFailureAt("pagination_"+key, "connection_identity", fmt.Errorf("history pagination identity mismatch"))
			}
			nxt := historyMap(parent[key])
			if nextTotal, ok := historyInt(nxt["totalCount"]); !ok || nextTotal != total {
				return fmt.Errorf("changed or missing history %s count", key)
			}
			a, ok := conn["nodes"].([]any)
			if !ok {
				return requestFailureAt("pagination_"+key, "connection_shape", fmt.Errorf("missing history nodes"))
			}
			b, ok := nxt["nodes"].([]any)
			if !ok || len(b) == 0 {
				return requestFailureAt("pagination_"+key, "connection_shape", fmt.Errorf("empty history continuation"))
			}
			conn["nodes"] = append(a, b...)
			conn["pageInfo"] = nxt["pageInfo"]
		}
		children, ok := conn["nodes"].([]any)
		if !ok {
			return requestFailureAt("pagination_"+key, "connection_shape", fmt.Errorf("missing history nodes"))
		}
		if total != len(children) {
			return requestFailureAt("pagination_"+key, "connection_count", fmt.Errorf("incomplete history %s count", key))
		}
		ids := map[string]bool{}
		for _, child := range children {
			m := historyMap(child)
			id := historyString(m["id"])
			if id == "" || ids[id] {
				return requestFailureAt("pagination_"+key, "connection_identity", fmt.Errorf("missing or duplicate history child identity"))
			}
			ids[id] = true
			if err := h.hydrate(ctx, m); err != nil {
				return err
			}
		}
	}
	return nil
}

func historyItem(node map[string]any) (HistoryItem, error) {
	var item HistoryItem
	typ := historyString(node["__typename"])
	if typ != "Issue" && typ != "PullRequest" {
		return item, fmt.Errorf("invalid history item type")
	}
	if typ == "PullRequest" {
		node = withoutPendingHistoryDrafts(node)
	}
	row := historyProjection(node)
	// A PR database ID belongs to the PullRequest, not its backing Issue.
	// Leave it unresolved for the syncer; retain both provider IDs as evidence.
	if typ == "PullRequest" {
		row["id"] = nil
	}
	row["number"] = node["number"]
	row["title"] = node["title"]
	row["state"] = strings.ToLower(historyString(node["state"]))
	if row["state"] == "merged" {
		row["state"] = "closed"
	}
	row["closed_at"] = node["closedAt"]
	row["locked"] = node["locked"]
	row["active_lock_reason"] = node["activeLockReason"]
	row["labels"] = historyNodes(node, "labels")
	assignees := []map[string]any{}
	for _, a := range historyNodes(node, "assignees") {
		assignees = append(assignees, historyActorMap(a))
	}
	row["assignees"] = assignees
	row["comments"] = historyMap(node["comments"])["totalCount"]
	for _, v := range historyNodes(node, "comments") {
		item.Comments = append(item.Comments, historyProjection(v))
	}
	if typ == "PullRequest" {
		row["draft"] = node["isDraft"]
		row["pull_request"] = map[string]any{"merged_at": node["mergedAt"], "html_url": node["url"]}
		pull := historyProjection(node)
		pull["number"] = node["number"]
		pull["title"] = node["title"]
		pull["state"] = row["state"]
		pull["draft"] = node["isDraft"]
		pull["merged"] = node["merged"]
		pull["merged_at"] = node["mergedAt"]
		pull["closed_at"] = node["closedAt"]
		pull["merged_by"] = historyActorMap(historyMap(node["mergedBy"]))
		pull["merge_commit_sha"] = historyMap(node["mergeCommit"])["oid"]
		pull["mergeable_state"] = strings.ToLower(historyString(node["mergeStateStatus"]))
		pull["additions"] = node["additions"]
		pull["deletions"] = node["deletions"]
		pull["changed_files"] = node["changedFiles"]
		for _, side := range []string{"head", "base"} {
			pull[side] = map[string]any{"sha": node[side+"RefOid"], "ref": node[side+"RefName"], "repo": map[string]any{"full_name": historyMap(node[side+"Repository"])["nameWithOwner"]}}
		}
		item.Pull = pull
		inlineByID := map[string]map[string]any{}
		for _, v := range historyNodes(node, "reviews") {
			r := historyProjection(v)
			r["state"] = v["state"]
			r["submitted_at"] = v["submittedAt"]
			r["commit_id"] = historyMap(v["commit"])["oid"]
			item.Reviews = append(item.Reviews, r)
			for _, comment := range historyNodes(v, "comments") {
				if _, exists := inlineByID[historyString(comment["id"])]; exists {
					continue
				}
				p := historyInlineProjection(comment)
				p["pull_request_review_id"] = v["fullDatabaseId"]
				inlineByID[historyString(comment["id"])] = p
				item.ReviewComments = append(item.ReviewComments, p)
			}
		}
		// A comment's review association is nullable. Threads independently
		// supply standalone comments; review bodies and their metadata stay above.
		for _, thread := range historyNodes(node, "reviewThreads") {
			item.ReviewThreads = append(item.ReviewThreads, thread)
			for _, comment := range historyNodes(thread, "comments") {
				id := historyString(comment["id"])
				if _, exists := inlineByID[id]; exists {
					continue
				}
				p := historyInlineProjection(comment)
				inlineByID[id] = p
				item.ReviewComments = append(item.ReviewComments, p)
			}
		}
	}
	item.Thread = row
	return item, nil
}

// withoutPendingHistoryDrafts removes those drafts from a hydrated pull request
// before any projection, including the retained _graphql object. Connections
// that change keep a consistent count; unchanged ones are returned as is.
func withoutPendingHistoryDrafts(node map[string]any) map[string]any {
	reviews, reviewsChanged := filteredHistoryConnection(historyMap(node["reviews"]), func(review map[string]any) (map[string]any, bool, bool) {
		return review, !isPendingReview(review["state"]), false
	})
	threads, threadsChanged := filteredHistoryConnection(historyMap(node["reviewThreads"]), func(thread map[string]any) (map[string]any, bool, bool) {
		comments, changed := filteredHistoryConnection(historyMap(thread["comments"]), func(comment map[string]any) (map[string]any, bool, bool) {
			return comment, !isPendingReview(comment["state"]), false
		})
		if !changed {
			return thread, true, false
		}
		if nodes, _ := comments["nodes"].([]any); len(nodes) == 0 {
			return nil, false, true // the thread exists only in the draft
		}
		filtered := maps.Clone(thread)
		filtered["comments"] = comments
		return filtered, true, true
	})
	if !reviewsChanged && !threadsChanged {
		return node
	}
	out := maps.Clone(node)
	if reviewsChanged {
		out["reviews"] = reviews
	}
	if threadsChanged {
		out["reviewThreads"] = threads
	}
	return out
}

func filteredHistoryConnection(conn map[string]any, keep func(map[string]any) (map[string]any, bool, bool)) (map[string]any, bool) {
	nodes, ok := conn["nodes"].([]any)
	if !ok {
		return conn, false
	}
	kept := make([]any, 0, len(nodes))
	changed := false
	for _, node := range nodes {
		child, retain, replaced := keep(historyMap(node))
		if !retain {
			changed = true
			continue
		}
		if replaced {
			changed = true
			kept = append(kept, child)
			continue
		}
		kept = append(kept, node)
	}
	if !changed {
		return conn, false
	}
	out := maps.Clone(conn)
	out["nodes"] = kept
	out["totalCount"] = len(kept)
	return out, true
}

func historyInlineProjection(comment map[string]any) map[string]any {
	p := historyProjection(comment)
	for dest, src := range map[string]string{"path": "path", "diff_hunk": "diffHunk", "line": "line", "start_line": "startLine", "original_line": "originalLine", "original_start_line": "originalStartLine", "position": "position", "original_position": "originalPosition", "subject_type": "subjectType"} {
		p[dest] = comment[src]
	}
	p["in_reply_to_id"] = historyMap(comment["replyTo"])["fullDatabaseId"]
	p["pull_request_review_id"] = historyMap(comment["pullRequestReview"])["fullDatabaseId"]
	p["commit_id"] = historyMap(comment["commit"])["oid"]
	p["original_commit_id"] = historyMap(comment["originalCommit"])["oid"]
	return p
}

func historyProjection(node map[string]any) map[string]any {
	return map[string]any{"id": node["fullDatabaseId"], "node_id": node["id"], "body": node["body"], "user": historyActorMap(historyMap(node["author"])), "author_association": node["authorAssociation"], "created_at": node["createdAt"], "updated_at": node["updatedAt"], "html_url": node["url"], "_gitcrawl_source": "graphql", "_graphql": node}
}
func historyActorMap(a map[string]any) map[string]any {
	if a == nil {
		return nil
	}
	login := historyString(a["login"])
	typ := historyString(a["__typename"])
	if typ == "Bot" && !strings.HasSuffix(login, "[bot]") {
		login += "[bot]"
	}
	return map[string]any{"login": login, "type": typ, "node_id": a["id"], "html_url": a["url"]}
}
func historyNodes(node map[string]any, key string) []map[string]any {
	var out []map[string]any
	values, _ := historyMap(node[key])["nodes"].([]any)
	for _, v := range values {
		out = append(out, historyMap(v))
	}
	return out
}
func historyMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func historyString(v any) string      { s, _ := v.(string); return s }
func historyInt(v any) (int, bool) {
	switch n := v.(type) {
	case json.Number:
		i, e := strconv.Atoi(string(n))
		return i, e == nil
	case int:
		return n, true
	case float64:
		return int(n), n == float64(int(n))
	}
	return 0, false
}
