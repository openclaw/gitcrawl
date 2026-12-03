package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const productiveRepositoryJSON = `"repository":{"id":"R1","databaseId":1,"nameWithOwner":"a/b","isPrivate":false,"visibility":"PUBLIC","issues":{"totalCount":1,"pageInfo":{"hasNextPage":false},"nodes":[{"number":1,"updatedAt":"2026-01-01T00:00:00Z"}]}}`

var productiveRepo = OrgRepository{ID: 1, NodeID: "R1", FullName: "a/b"}

func productiveDiscovery(c *Client, ctx context.Context) error {
	return c.RunOrgContentTurn(ctx, func(ctx context.Context) error {
		_, err := c.UpdatedNumbers(WithOrgRepository(ctx, productiveRepo), "a", "b", "issues", "", time.Time{})
		return err
	})
}

// The original two independent counterexamples, plus policy and writer outcomes.
// Never let a whole-operation error mask an erroneous offer: inspect the local
// decision before returning, then (deliberately) swallow errors in the turn.
func TestOrgContentAcceptanceBoundary(t *testing.T) {
	for _, mode := range []string{"history quota only", "incomplete page", "malformed response", "private page", "rejected node", "empty page", "filtered page", "zero cost", "later actor", "later standalone quota", "later invalid selection", "later writer error", "late superseded turn", "standalone discovery", "unavailable next credential", "unavailable standalone REST quota", "abandoned turn", "successful page"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			reset := now.Add(time.Hour)
			gql, content := 0, 0
			unavailable := false
			c := New(Options{TokenProvider: func(context.Context) (string, error) {
				if unavailable || (mode == "history quota only" && gql >= 2) {
					return "", errors.New("unavailable before content")
				}
				return "fixture", nil
			}, HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
				h := http.Header{}
				h.Set("Date", now.Format(http.TimeFormat))
				body := "{}"
				switch req.URL.Path {
				case "/rate_limit":
					body = fmt.Sprintf(`{"resources":{"core":{"limit":20000,"remaining":19001,"reset":%d}}}`, reset.Unix())
				case "/repos/a/b/issues/1":
					h.Set("X-Ratelimit-Resource", "core")
					h.Set("X-Ratelimit-Remaining", "19000")
					h.Set("X-Ratelimit-Limit", "20000")
					h.Set("X-Ratelimit-Reset", fmt.Sprint(reset.Unix()))
				case "/graphql":
					gql++
					q, _ := io.ReadAll(req.Body)
					fields := ""
					cost := 1
					if strings.Contains(string(q), "nodes(ids:") {
						fields = `,"nodes":[{"id":"B1","__typename":"Bot","login":"bot","url":"https://example.org","createdAt":null}]`
					}
					if strings.Contains(string(q), "repository(") {
						content++
						fields = "," + productiveRepositoryJSON
						switch mode {
						case "incomplete page":
							fields = fields[:strings.Index(fields, `,"pageInfo"`)] + "}}"
						case "private page":
							fields = strings.Replace(fields, `"visibility":"PUBLIC"`, `"visibility":"PRIVATE"`, 1)
						case "rejected node":
							fields = strings.Replace(fields, `"number":1`, `"number":0`, 1)
						case "empty page":
							fields = strings.Replace(fields, `"totalCount":1`, `"totalCount":0`, 1)
							fields = strings.Replace(fields, `[{"number":1,"updatedAt":"2026-01-01T00:00:00Z"}]`, `[]`, 1)
						case "zero cost":
							cost = 0
						}
					}
					body = fmt.Sprintf(`{"data":{"rateLimit":{"cost":%d,"remaining":18000,"limit":20000,"resetAt":%q}%s}}`, cost, reset.Format(time.RFC3339), fields)
					if mode == "malformed response" && fields != "" {
						body = `{not JSON}`
					}

				default:
					t.Fatalf("unexpected route %s", req.URL.Path)
				}
				return &http.Response{Request: req, StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}).OrgExpansionClient()
			ctx, meter := WithOrgQuotaMeter(t.Context())
			if _, err := c.GetIssue(ctx, "a", "b", 1, nil); err != nil {
				t.Fatal(err)
			}
			ctx = WithOrgRepository(ctx, productiveRepo)
			assertCredit := func(want bool) {
				t.Helper()
				_, _, ok, d := c.OrgExpansionDecision(time.Now())
				if ok != want {
					t.Fatalf("credit=%t want %t: %+v", ok, want, d)
				}
			}
			var operationErr error
			writerErr := errors.New("rejected writer transaction")
			err := c.RunOrgContentTurn(ctx, func(turn context.Context) error {
				if mode == "history quota only" {
					_, operationErr = c.FetchGraphQLHistory(turn, "a", "b", []int{1}, nil)
				} else {
					var since time.Time
					if mode == "filtered page" {
						since = now
					}
					_, operationErr = c.UpdatedNumbers(turn, "a", "b", "issues", "", since)
				}
				assertCredit(false)
				switch mode {
				case "later actor":
					_, operationErr = c.AnalyticsNodes(WithOrgActors(turn, nil), []string{"B1"}, true)
				case "later standalone quota":
					_, _, operationErr = c.AnalyticsRateLimit(turn)
				case "later invalid selection":
					_, operationErr = c.UpdatedNumbers(turn, "a", "b", "bad", "", time.Time{})
				case "later writer error":
					return writerErr
				case "late superseded turn":
					return c.RunOrgContentTurn(turn, func(context.Context) error { return nil })
				}
				return nil
			})
			wantError := mode == "private page" || mode == "malformed response" || mode == "incomplete page" || mode == "rejected node" || mode == "history quota only" || mode == "later invalid selection"
			if (operationErr != nil) != wantError || (err == writerErr) != (mode == "later writer error") {
				t.Fatalf("operation=%v writer=%v", operationErr, err)
			}
			// A failed operation before HTTP must also invalidate a previously
			// published receipt, not just stop a new one from being offered.
			if mode == "unavailable next credential" || mode == "unavailable standalone REST quota" {
				assertCredit(true)
				unavailable = true
				if mode == "unavailable next credential" {
					_, err = c.UpdatedNumbers(ctx, "a", "b", "issues", "", time.Time{})
				} else {
					_, err = c.GetRateLimits(ctx, nil)
				}
				if err == nil {
					t.Fatal("credential rejection missing")
				}
			}
			if mode == "standalone discovery" {
				assertCredit(true)
				if _, err := c.UpdatedNumbers(ctx, "a", "b", "issues", "", time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "abandoned turn" {
				assertCredit(true)
				c.RunOrgContentTurn(ctx, func(context.Context) error { return nil })
			}
			assertCredit(mode == "successful page")
			wantG, wantContent := 2, 1
			switch mode {
			case "history quota only":
				wantContent = 0
			case "standalone discovery":
				wantG, wantContent = 4, 2
			case "later actor":
				wantG = 4
			case "later standalone quota":
				wantG = 3
			}
			u := meter.Snapshot()
			points, measured := wantG, wantG
			if mode == "malformed response" {
				points--
				measured--
			}
			if mode == "zero cost" {
				points--
			}
			if gql != wantG || content != wantContent || u.Attempts != wantG || u.MeasuredRequests != measured || u.MeasuredPoints != points {
				t.Fatalf("graphql=%d content=%d usage=%+v", gql, content, u)
			}
		})
	}
}
