package github

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

var ErrFiniteHistoryVersionChanged = errors.New("prepared source history version changed")

func (c *Client) ConfirmFiniteVersions(ctx context.Context, r OrgRepository, numbers []int, items []HistoryItem) error {
	pinned, org, ok := OrgHistoryPin(ctx)
	if !ok || org <= 0 || !r.valid() || pinned != r || len(numbers) == 0 || len(numbers) > 25 || len(numbers) != len(items) {
		return errOrgIdentity
	}
	owner, repo, _ := strings.Cut(r.FullName, "/")
	var fields strings.Builder
	for i, n := range numbers {
		if n < 1 {
			return errOrgIdentity
		}
		fmt.Fprintf(&fields, "n%d:issueOrPullRequest(number:%d){__typename ... on Issue{id number updatedAt repository{%s}} ... on PullRequest{id number updatedAt repository{%s}}} ", i, n, orgRepositoryFields, orgRepositoryFields)
	}
	query := "query($owner:String!,$repo:String!){rateLimit{cost remaining limit resetAt} repository(owner:$owner,name:$repo){" + orgRepositoryFields + " owner{__typename login ... on Organization{databaseId}} " + fields.String() + "}}"
	var data map[string]any
	if e := c.doGraphQLReceipt(ctx, query, map[string]any{"owner": owner, "repo": repo}, nil, &data, nil); e != nil {
		return e
	}
	rr := historyMap(data["repository"])
	o := historyMap(rr["owner"])
	oid, idOK := historyInt(o["databaseId"])
	if !matchesOrgRepository(r, rr) || !idOK || int64(oid) != org || o["__typename"] != "Organization" || o["login"] != owner || len(o) != 3 {
		return errOrgIdentity
	}
	for i, want := range items {
		v := historyMap(rr[fmt.Sprint("n", i)])
		if v == nil {
			return ErrFiniteHistoryVersionChanged
		}
		number, ok := historyInt(v["number"])
		kind := "Issue"
		if want.Pull != nil {
			kind = "PullRequest"
		}
		if !matchesOrgRepository(r, historyMap(v["repository"])) || !ok || number != numbers[i] || v["__typename"] != kind {
			return errOrgIdentity
		}
		at, a := time.Parse(time.RFC3339Nano, historyString(v["updatedAt"]))
		bt, b := time.Parse(time.RFC3339Nano, historyString(want.Thread["updated_at"]))
		if v["id"] != want.Thread["node_id"] || a != nil || b != nil || !at.Equal(bt) {
			return ErrFiniteHistoryVersionChanged
		}
	}
	return nil
}
