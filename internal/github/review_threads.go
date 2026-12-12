package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const pullReviewThreadsQuery = `
query($owner: String!, $repo: String!, $pr: Int!, $cursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $pr) {
      reviewThreads(first: 100, after: $cursor) {
        nodes {
          id
          isResolved
          isOutdated
          path
          line
          startLine
          viewerCanResolve
          viewerCanUnresolve
          viewerCanReply
          comments(first: 100) {
            nodes {
              id
              databaseId
              body
              state
              author { login __typename }
              path
              diffHunk
              createdAt
              updatedAt
              url
            }
            pageInfo {
              hasNextPage
              endCursor
            }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  }
}
`

const pullReviewThreadCommentsQuery = `
query($threadID: ID!, $cursor: String) {
  node(id: $threadID) {
    ... on PullRequestReviewThread {
      comments(first: 100, after: $cursor) {
        nodes {
          id
          databaseId
          body
          state
          author { login __typename }
          path
          diffHunk
          createdAt
          updatedAt
          url
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  }
}
`

type pullReviewThreadsResponse struct {
	Repository struct {
		PullRequest *struct {
			ReviewThreads struct {
				Nodes    []map[string]any `json:"nodes"`
				PageInfo struct {
					HasNextPage bool   `json:"hasNextPage"`
					EndCursor   string `json:"endCursor"`
				} `json:"pageInfo"`
			} `json:"reviewThreads"`
		} `json:"pullRequest"`
	} `json:"repository"`
}

type pullReviewThreadCommentsResponse struct {
	Node *struct {
		Comments reviewThreadCommentsConnection `json:"comments"`
	} `json:"node"`
}

type reviewThreadCommentsConnection struct {
	Nodes    []map[string]any `json:"nodes"`
	PageInfo struct {
		HasNextPage bool   `json:"hasNextPage"`
		EndCursor   string `json:"endCursor"`
	} `json:"pageInfo"`
}

type graphqlEnvelope struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables"`
}

type graphqlResponseEnvelope struct {
	Data      json.RawMessage        `json:"data"`
	Errors    []graphqlResponseError `json:"errors"`
	RawErrors json.RawMessage        `json:"-"`
}

type graphqlResponseError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Path    []any  `json:"path"`
}

// ListPullReviewThreads fetches GitHub's review-thread graph for a pull request.
func (c *Client) ListPullReviewThreads(ctx context.Context, owner, repo string, number int, reporter Reporter) ([]map[string]any, error) {
	c.DiscardOrgContent()
	// This legacy query has no repository evidence.
	if _, scoped := orgRepository(ctx); scoped {
		return nil, errOrgIdentity
	}
	var out []map[string]any
	var cursor string
	seen := make(map[string]struct{})
	for {
		vars := map[string]any{
			"owner": owner,
			"repo":  repo,
			"pr":    number,
		}
		if cursor != "" {
			vars["cursor"] = cursor
		}
		var resp pullReviewThreadsResponse
		if err := c.doGraphQL(ctx, pullReviewThreadsQuery, vars, reporter, &resp); err != nil {
			return nil, err
		}
		if resp.Repository.PullRequest == nil {
			return nil, fmt.Errorf("pull request #%d not found in %s/%s", number, owner, repo)
		}
		page := resp.Repository.PullRequest.ReviewThreads
		for _, thread := range page.Nodes {
			if err := c.completeReviewThreadComments(ctx, thread, reporter); err != nil {
				return nil, err
			}
		}
		out = append(out, page.Nodes...)
		if !page.PageInfo.HasNextPage {
			break
		}
		next := page.PageInfo.EndCursor
		if next == "" {
			return nil, fmt.Errorf("review threads page missing endCursor")
		}
		if _, ok := seen[next]; ok {
			return nil, fmt.Errorf("review threads page repeated endCursor %q", next)
		}
		seen[next] = struct{}{}
		cursor = next
	}
	return withoutPendingThreadComments(out), nil
}

func (c *Client) completeReviewThreadComments(ctx context.Context, thread map[string]any, reporter Reporter) error {
	threadID, _ := thread["id"].(string)
	if threadID == "" {
		return nil
	}
	comments := reviewThreadCommentsFromMap(thread["comments"])
	if !comments.PageInfo.HasNextPage {
		return nil
	}
	seen := make(map[string]struct{})
	for comments.PageInfo.HasNextPage {
		cursor := comments.PageInfo.EndCursor
		if cursor == "" {
			return fmt.Errorf("review thread %s comments page missing endCursor", threadID)
		}
		if _, ok := seen[cursor]; ok {
			return fmt.Errorf("review thread %s comments page repeated endCursor %q", threadID, cursor)
		}
		seen[cursor] = struct{}{}
		vars := map[string]any{"threadID": threadID, "cursor": cursor}
		var resp pullReviewThreadCommentsResponse
		if err := c.doGraphQL(ctx, pullReviewThreadCommentsQuery, vars, reporter, &resp); err != nil {
			return err
		}
		if resp.Node == nil {
			return fmt.Errorf("review thread %s not found", threadID)
		}
		comments.Nodes = append(comments.Nodes, resp.Node.Comments.Nodes...)
		comments.PageInfo = resp.Node.Comments.PageInfo
	}
	thread["comments"] = map[string]any{
		"nodes": comments.Nodes,
		"pageInfo": map[string]any{
			"hasNextPage": comments.PageInfo.HasNextPage,
			"endCursor":   comments.PageInfo.EndCursor,
		},
	}
	return nil
}

func reviewThreadCommentsFromMap(value any) reviewThreadCommentsConnection {
	var out reviewThreadCommentsConnection
	raw, ok := value.(map[string]any)
	if !ok {
		return out
	}
	switch nodes := raw["nodes"].(type) {
	case []map[string]any:
		out.Nodes = append(out.Nodes, nodes...)
	case []any:
		out.Nodes = make([]map[string]any, 0, len(nodes))
		for _, node := range nodes {
			if mapped, ok := node.(map[string]any); ok {
				out.Nodes = append(out.Nodes, mapped)
			}
		}
	}
	pageInfo, _ := raw["pageInfo"].(map[string]any)
	if hasNextPage, ok := pageInfo["hasNextPage"].(bool); ok {
		out.PageInfo.HasNextPage = hasNextPage
	}
	if endCursor, ok := pageInfo["endCursor"].(string); ok {
		out.PageInfo.EndCursor = endCursor
	}
	return out
}

func (c *Client) doGraphQL(ctx context.Context, query string, variables map[string]any, reporter Reporter, out any) error {
	return c.doGraphQLRequest(ctx, query, variables, reporter, out, graphQLRequestOptions{})
}

type graphQLRequestOptions struct {
	receipt      **orgQuotaAttempt
	retryAppRead bool
	rejection    graphQLRejectionHandler
}

type graphQLRejectionHandler func(json.RawMessage, json.RawMessage, string) error

func (c *Client) doGraphQLRequest(ctx context.Context, query string, variables map[string]any, reporter Reporter, out any, options graphQLRequestOptions) error {
	c.DiscardOrgContent()
	receipt := options.receipt
	if receipt != nil {
		*receipt = nil
	}
	var shared *appQuotaRequest
	if c.appQuota != nil {
		query = withAppQuotaGraphQLField(query)
		ctx = context.WithValue(ctx, appQuotaGraphQLRequestKey{}, &shared)
		defer func() {
			if shared != nil {
				shared.close()
			}
		}()
	}
	payload, err := json.Marshal(graphqlEnvelope{Query: query, Variables: variables})
	if err != nil {
		return fmt.Errorf("encode graphql request: %w", err)
	}
	var envelope graphqlResponseEnvelope
	response, err := c.doWithToken(ctx, http.MethodPost, c.graphQLURL, bytes.NewReader(payload), reporter, nil, options.retryAppRead)
	if err != nil {
		return requestFailureAt("graphql_request", "", err)
	}
	defer response.Body.Close()
	reader := &historyResponseReader{reader: response.Body, hash: sha256.New()}
	var input io.Reader = reader
	if c.graphQLResponseLimit > 0 {
		input = io.LimitReader(reader, c.graphQLResponseLimit+1)
	}
	_, scoped := orgRepository(ctx)
	var decodeErr error
	if options.rejection != nil {
		decodeErr = decodeGraphQLEnvelope(input, &envelope, true)
	} else if scoped {
		decodeErr = decodeOrgGraphQLEnvelope(input, &envelope)
	} else {
		decodeErr = decodeJSON(input, &envelope)
	}
	reporter.Printf("[github] graphql bytes %d", reader.read)
	if c.graphQLResponseLimit > 0 && reader.read > c.graphQLResponseLimit {
		failure := reader.failure(fmt.Errorf("review-state response exceeded byte limit"))
		failure.Stage = "response_size"
		return failure
	}
	if err := decodeErr; err != nil {
		return reader.failure(fmt.Errorf("decode github response: %w", err))
	}
	acceptedQuota := orgQuotaResponse(response, envelope.Data)
	// A complete response can acknowledge billing even when GitHub rejects its data.
	if c.appQuota != nil {
		data, rate, err := takeAppQuotaGraphQLField(envelope.Data)
		if err != nil {
			return reader.failure(err)
		}
		envelope.Data = data
		if shared != nil {
			if err := shared.settleGraphQL(rate, c.reserve); err != nil {
				return requestFailureAt("graphql_response", "", fmt.Errorf("settle shared GitHub App quota: %w", err))
			}
		}
	}
	if len(envelope.Errors) > 0 {
		// A typed unavailable result needs the complete, unambiguous response.
		// Run this only after quota settlement; a partial hash is not evidence.
		if !scoped && options.rejection != nil && response.StatusCode == http.StatusOK && reader.read == reader.hashed {
			if err := options.rejection(envelope.Data, envelope.RawErrors, fmt.Sprintf("%x", reader.hash.Sum(nil))); err != nil {
				return err
			}
		}
		if scoped {
			// The ordinary error classifier still receives GitHub's type/path,
			// but partial data and provider prose must not enter its receipt.
			envelope.Data = nil
			for i := range envelope.Errors {
				envelope.Errors[i].Message = "organization query rejected"
			}
		}
		messages := make([]string, 0, len(envelope.Errors))
		for _, graphqlErr := range envelope.Errors {
			messages = append(messages, graphqlErr.Message)
		}
		var rejected any
		_ = decodeJSON(bytes.NewReader(envelope.Data), &rejected)
		cause := fmt.Errorf("github graphql: %s", strings.Join(messages, "; "))
		for _, graphqlErr := range envelope.Errors {
			if graphqlErr.Type == "RATE_LIMITED" {
				if scoped {
					cause = errors.Join(cause, orgGraphQLThrottle(response.Header))
				} else {
					cause = graphQLRateLimitedError{cause}
				}
				break
			}
		}
		if scoped {
			// A repository-root denial supersedes prior REST confirmation. A
			// missing child is item debt, not evidence of lost repository access.
			for _, failure := range envelope.Errors {
				if (failure.Type == "FORBIDDEN" || failure.Type == "NOT_FOUND") && len(failure.Path) == 1 && failure.Path[0] == "repository" {
					cause = errors.Join(cause, errOrgIdentity)
					break
				}
			}
		}
		return graphQLRejection(rejected, envelope.Errors, cause)
	}
	if len(envelope.Data) == 0 || string(envelope.Data) == "null" {
		return historyFailure("missing_data", 0, nil, fmt.Errorf("github graphql response missing data"))
	}
	if err := decodeJSON(bytes.NewReader(envelope.Data), out); err != nil {
		return historyFailure("response_decode", 0, nil, fmt.Errorf("decode github graphql data: %w", err))
	}
	if acceptedQuota && receipt != nil {
		*receipt, _ = response.Request.Context().Value(orgAttemptKey{}).(*orgQuotaAttempt)
	}
	return nil
}
