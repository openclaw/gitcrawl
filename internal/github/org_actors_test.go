package github

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func TestOrgActorSourceAdmission(t *testing.T) {
	public := func() map[string]any {
		return map[string]any{"id": "R_good", "nameWithOwner": "org/repo", "visibility": "PUBLIC", "isPrivate": false}
	}
	fixture := map[string]any{}
	var good, bad []string
	for _, kind := range []string{"Issue", "PullRequest", "IssueComment", "PullRequestReview", "PullRequestReviewComment"} {
		n := map[string]any{"id": kind, "__typename": kind, "author": map[string]any{"id": "author", "__typename": "User", "login": "octo"}}
		switch kind {
		case "PullRequestReview", "PullRequestReviewComment":
			n["pullRequest"] = map[string]any{"repository": public()}
		default:
			n["repository"] = public()
		}
		fixture[kind] = n
		good = append(good, kind)
	}
	for _, tc := range []struct {
		key   string
		value any
	}{{"visibility", nil}, {"visibility", "INTERNAL"}, {"visibility", "PRIVATE"}, {"isPrivate", nil}, {"isPrivate", true}, {"isPrivate", "false"}, {"id", nil}, {"id", "R_recreated"}, {"nameWithOwner", nil}, {"nameWithOwner", "other/repo"}} {
		r := public()
		r[tc.key] = tc.value
		id := string(rune('a' + len(bad)))
		fixture[id] = map[string]any{"id": id, "__typename": "Issue", "author": nil, "repository": r}
		bad = append(bad, id)
	}
	fixture["missing"] = nil
	fixture["misplaced"] = map[string]any{"id": "misplaced", "__typename": "PullRequestReview", "author": nil, "repository": public()}
	fixture["wrong-source"] = map[string]any{"id": "other-source", "__typename": "Issue", "author": nil, "repository": public()}
	bad = append(bad, "missing", "misplaced", "wrong-source")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query     string
			Variables struct{ IDs []string }
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if strings.Count(req.Query, "repository{id nameWithOwner isPrivate visibility}") != 5 || strings.Count(req.Query, "pullRequest{repository") != 2 {
			t.Error("identity evidence is not requested for every source type", req.Query)
		}
		var nodes []any
		for _, id := range req.Variables.IDs {
			nodes = append(nodes, fixture[id])
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"nodes": nodes}})
	}))
	defer server.Close()
	c := New(Options{Token: "fixture", BaseURL: server.URL})
	ctx := WithOrgActors(context.Background(), func(nodeID, fullName string) bool { return nodeID == "R_good" && fullName == "org/repo" })
	nodes, err := c.AnalyticsNodes(ctx, append(slices.Clone(good), bad...), false)
	var rejection *AnalyticsNodesError
	if nodes != nil || !errors.As(err, &rejection) || !slices.Equal(rejection.IDs, bad) {
		t.Fatalf("mixed batch: nodes=%v error=%+v", nodes, rejection)
	}
	nodes, err = c.AnalyticsNodes(ctx, good, false)
	if err != nil || len(nodes) != len(good) {
		t.Fatalf("healthy peers unavailable: %v %v", nodes, err)
	}
	nodes, err = c.AnalyticsNodes(WithOrgActors(context.Background(), nil), good, false)
	if nodes != nil || !errors.As(err, &rejection) || !slices.Equal(rejection.IDs, good) {
		t.Fatal("nil admission did not deny every source")
	}
}

func TestOrgActorProfileAndUnscopedSource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req graphqlEnvelope
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if strings.Contains(req.Query, "repository") {
			t.Error("unexpected repository lookup")
		}
		n := map[string]any{"id": "node", "__typename": "Issue", "author": map[string]any{"id": "user"}}
		if strings.Contains(req.Query, "... on Actor {") {
			n = map[string]any{"id": "node", "__typename": "User", "login": "octo", "name": "Octo", "bio": nil, "url": "u", "createdAt": "then", "email": "unrequested"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"nodes": []any{n}}})
	}))
	defer server.Close()
	c := New(Options{Token: "fixture", BaseURL: server.URL})
	nodes, err := c.AnalyticsNodes(context.Background(), []string{"node"}, false)
	if err != nil || len(nodes) != 1 || historyMap(nodes[0]["author"])["id"] != "user" {
		t.Fatalf("non-org enrichment changed: %v %v", nodes, err)
	}
	ctx := WithOrgActors(context.Background(), func(string, string) bool { t.Fatal("profile used repository admission"); return false })
	nodes, err = c.AnalyticsNodes(ctx, []string{"node"}, true)
	if err != nil || len(nodes) != 1 || len(nodes[0]) != 7 || nodes[0]["login"] != "octo" || nodes[0]["name"] != "Octo" {
		t.Fatalf("unexpected public profile %v %v", nodes, err)
	}
	if _, leaked := nodes[0]["email"]; leaked {
		t.Fatal("unrequested field reached profile evidence")
	}
}

func TestOrgActorValidatesWireEvidenceBeforeProjection(t *testing.T) {
	const repo = `"id":"R_ok","nameWithOwner":"org/repo","isPrivate":false,"visibility":"PUBLIC"`
	const author = `"id":"A","login":"octo","__typename":"User"`
	source := `{"id":"N","__typename":"PullRequestReview","author":{` + author + `,"email":"secret"},"body":"secret","pullRequest":{"title":"secret","repository":{` + repo + `,"description":"secret"}}}`
	profile := `{"id":"N","__typename":"Organization","login":"octo","url":"u","bio":"secret"}`
	for _, tc := range []struct {
		name             string
		node             string
		profiles, accept bool
		tail             string
	}{
		{"source", source, false, true, ""}, {"profile", profile, true, true, ""},
		{"duplicate visibility", strings.Replace(source, `"isPrivate":false`, `"isPrivate":true,"isPrivate":false`, 1), false, false, ""},
		{"duplicate nested author", strings.Replace(source, `"id":"A"`, `"id":"B","id":"A"`, 1), false, false, ""},
		{"duplicate profile ID", strings.Replace(profile, `"id":"N"`, `"id":"B","id":"N"`, 1), true, false, ""},
		{"changed profile ID", strings.Replace(profile, `"id":"N"`, `"id":"B"`, 1), true, false, ""},
		{"nonactor", strings.Replace(profile, "Organization", "Repository", 1), true, false, ""},
		{"null without error", "null", true, false, ""}, {"unexpected scalar", "42", true, false, ""},
		{"trailing", source, false, false, "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"data":{"nodes":[` + tc.node + `]}}` + tc.tail
			c := New(Options{HTTPClient: &http.Client{Transport: appTestTransportFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{Request: r, StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
			})}})
			ctx := WithOrgActors(context.Background(), func(id, name string) bool { return id == "R_ok" && name == "org/repo" })
			nodes, err := c.AnalyticsNodes(ctx, []string{"N"}, tc.profiles)
			if !tc.accept {
				if err == nil || nodes != nil {
					t.Fatalf("invalid evidence escaped: %v %v", nodes, err)
				}
				return
			}
			raw, _ := json.Marshal(nodes)
			if err != nil || len(nodes) != 1 || strings.Contains(string(raw), "secret") {
				t.Fatalf("unsafe projection: %s %v", raw, err)
			}
		})
	}
}
