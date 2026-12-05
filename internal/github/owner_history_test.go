package github

import (
	"fmt"
	"strings"
	"testing"
)

func TestOwnerHistoryPinnedDenials(t *testing.T) {
	for _, mode := range []string{"missing", "null", "wrong-type", "wrong-login", "recycled-id", "string-id", "case-alias", "root-alias", "private", "transferred", "node-replacement", "second-page"} {
		t.Run(mode, func(t *testing.T) {
			pages := 0
			c := orgGuardClient(t, func(q string, data map[string]any) {
				if !strings.Contains(q, "issueOrPullRequest") {
					return
				}
				pages++
				r := orgGuardRepo()
				o := map[string]any{"databaseId": 99, "login": "fixture", "__typename": "Organization"}
				r["owner"] = o
				switch mode {
				case "missing":
					delete(r, "owner")
				case "null":
					r["owner"] = nil
				case "wrong-type":
					o["__typename"] = "User"
				case "wrong-login":
					o["login"] = "Fixture"
				case "recycled-id":
					o["databaseId"] = 100
				case "string-id":
					o["databaseId"] = "99"
				case "case-alias":
					o["Login"] = "foreign"
				case "root-alias":
					r["Owner"] = o
				case "private":
					r["isPrivate"] = true
				case "transferred":
					r["nameWithOwner"] = "else/repo"
				case "node-replacement":
					r["id"] = "R_new"
				case "second-page":
					if pages == 2 {
						o["databaseId"] = 100
					}
				}
				for i := 0; i < 25; i++ {
					n := orgGuardNode()
					n["number"] = (pages-1)*25 + i + 1
					r[fmt.Sprintf("n%d", i)] = n
				}
				data["repository"] = r
			})
			ctx := WithOrgID(WithOrgRepository(t.Context(), orgGuardWant), 99)
			numbers := []int{1}
			if mode == "second-page" {
				for i := 2; i <= 26; i++ {
					numbers = append(numbers, i)
				}
			}
			b, e := c.FetchGraphQLHistory(ctx, "fixture", "repo", numbers, nil)
			if !IsOrgIdentityError(e) || len(b.Items) != 0 || b.Repository != nil || (mode == "second-page" && pages != 2) {
				t.Fatal("accepted partial or conflicting history", pages, e)
			}
		})
	}
}
