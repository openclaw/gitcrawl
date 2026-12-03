package github

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

const backingFixture = `{"id":9007199254740993,"node_id":"PR_7","number":7,"repository_url":"https://api.github.com/repos/fixture/repo","pull_request":{"url":"https://api.github.com/repos/fixture/repo/pulls/7"},"labels":[{"name":"fixture"}]}`

func backingFixtureClient(t *testing.T, body string) *Client {
	t.Helper()
	return New(Options{HTTPClient: &http.Client{Transport: contentRetryTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || r.URL.Path != "/repos/fixture/repo/issues/7" {
			t.Fatalf("unexpected backing request %s %s", r.Method, r.URL.Path)
		}
		return &http.Response{StatusCode: 200, Request: r, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}})
}

func TestOrgBackingIssueStrictResponse(t *testing.T) {
	ctx := WithOrgRepository(t.Context(), orgGuardWant)
	sub := func(from, to string) string { return strings.Replace(backingFixture, from, to, 1) }
	atLimit := backingFixture + strings.Repeat(" ", orgBackingBytes-len(backingFixture))
	got, err := backingFixtureClient(t, atLimit).GetOrgBackingIssue(ctx, "fixture", "repo", 7, nil)
	if err != nil || got["id"] != json.Number("9007199254740993") || got["node_id"] != "PR_7" || len(got) != 5 || got["labels"] != nil {
		t.Fatalf("exact ID or identity projection lost: %v, %v", got, err)
	}
	for name, body := range map[string]string{
		"over limit after valid document":     atLimit + " ",
		"duplicate id":                        sub(`"id":`, `"id":17,"id":`),
		"duplicate escaped node":              sub(`"node_id":`, `"node\u005fid":"PR_other","node_id":`),
		"duplicate repository":                sub(`"repository_url":`, `"repository_url":"other","repository_url":`),
		"duplicate number":                    sub(`"number":`, `"number":12,"number":`),
		"duplicate pull marker":               sub(`"pull_request":`, `"pull_request":null,"pull_request":`),
		"duplicate nested url":                sub(`"url":`, `"url":"other","url":`),
		"duplicate in unrelated nested array": sub(`"name":`, `"name":"other","name":`),
		"wrong pull url":                      sub(`/pulls/7`, `/pulls/8`),
		"wrong repository":                    sub(`repo","pull_request`, `other","pull_request`),
		"missing node":                        sub(`"node_id":"PR_7",`, ``),
		"noncanonical node type":              sub(`"PR_7"`, `{}`),
		"wrong number":                        sub(`"number":7`, `"number":8`),
		"quoted number":                       sub(`"number":7`, `"number":"7"`),
		"quoted id":                           sub(`9007199254740993`, `"9007199254740993"`),
		"out of range id":                     sub(`9007199254740993`, `9223372036854775808`),
		"zero id":                             sub(`9007199254740993`, `0`),
		"trailing object":                     backingFixture + `{}`,
		"trailing junk":                       backingFixture + `!`,
		"truncated":                           backingFixture[:len(backingFixture)-1],
		"nonobject":                           `[]`,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := backingFixtureClient(t, body).GetOrgBackingIssue(ctx, "fixture", "repo", 7, nil)
			if got != nil || !IsOrgIdentityError(err) {
				t.Fatalf("ambiguous identity not denied: %v, %v", got, err)
			}
		})
	}
}

func TestOrgBackingIssueScope(t *testing.T) {
	c := backingFixtureClient(t, backingFixture)
	for _, ctx := range []context.Context{t.Context(), WithOrgRepository(t.Context(), OrgRepository{ID: 42, NodeID: "R_fixture", FullName: "other/repo"})} {
		if got, err := c.GetOrgBackingIssue(ctx, "fixture", "repo", 7, nil); got != nil || !IsOrgIdentityError(err) {
			t.Fatalf("unscoped lookup admitted: %v, %v", got, err)
		}
	}
	// Non-organization paths keep the existing provider decoder and full row.
	c = backingFixtureClient(t, strings.Replace(backingFixture, `"id":`, `"id":17,"id":`, 1)+`{}`)
	if row, err := c.GetIssue(t.Context(), "fixture", "repo", 7, nil); err != nil || row["labels"] == nil || row["id"] != json.Number("9007199254740993") {
		t.Fatalf("ordinary lookup changed: %v, %v", row, err)
	}
}
