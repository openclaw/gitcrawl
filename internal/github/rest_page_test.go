package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRESTPageOctopoolResumeAndFullRows(t *testing.T) {
	const cursor = "/repositories/42/pulls/7/reviews?per_page=2&page=2"
	calls := 0
	full := strings.Repeat("full body λ\x00", 1000)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req struct {
			Pool, Method, Path string
			Query              map[string][]string
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if r.Header.Get("Authorization") != "Bearer fixture" || req.Pool != "fixture" || req.Method != "GET" {
			t.Error("relay contract changed")
		}
		if req.Path == "/repos/example/project" {
			json.NewEncoder(w).Encode(map[string]any{"status": 200, "body": map[string]any{"id": 42}, "body_encoding": "json"})
			return
		}
		if req.Path != "/repos/example/project/pulls/7/reviews" || req.Query["per_page"][0] != "2" {
			t.Errorf("unexpected request: %+v", req)
		}
		headers := map[string]string{}
		rows := []map[string]any{{"id": json.Number("9007199254740993"), "body": full, "state": "APPROVED", "submitted_at": "2026-01-02T03:04:05Z"}, {"id": 2, "body": "private draft", "state": "PENDING"}}
		if len(req.Query["page"]) == 0 {
			headers["Link"] = "<https://api.github.com" + cursor + `>; rel="next"`
		} else {
			if page := req.Query["page"]; len(page) != 1 || page[0] != "2" {
				t.Errorf("resume page = %v, want [2]", page)
			}
			rows = []map[string]any{}
		}
		json.NewEncoder(w).Encode(map[string]any{"status": 200, "body": rows, "body_encoding": "json", "headers": headers})
	}))
	defer server.Close()
	client, err := NewOctopool(server.URL, "fixture", "fixture", "example/project")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.GetRepo(context.Background(), "example", "project", nil); err != nil {
		t.Fatal(err)
	}
	request := RESTPageRequest{Owner: "example", Repo: "project", Family: "pull_review", Number: 7, PerPage: 2}
	page, err := client.ReadRESTPage(context.Background(), request, nil)
	if err != nil || len(page.Rows) != 1 || fmt.Sprint(page.Rows[0]["id"]) != "9007199254740993" || page.Rows[0]["body"] != full || page.NextCursor != cursor {
		t.Fatalf("first page: %+v %v", page, err)
	}
	request.Cursor = page.NextCursor
	client, err = NewOctopool(server.URL, "fixture", "fixture", "example/project")
	if err != nil {
		t.Fatal(err)
	}
	if unbound, err := client.ReadRESTPage(context.Background(), request, nil); err == nil || len(unbound.Rows) != 0 || unbound.NextCursor != "" || calls != 2 {
		t.Fatalf("unbound resume: %+v %v calls=%d", unbound, err, calls)
	}
	if _, err = client.GetRepo(context.Background(), "example", "project", nil); err != nil {
		t.Fatal(err)
	}
	page, err = client.ReadRESTPage(context.Background(), request, nil)
	if err != nil || len(page.Rows) != 0 || page.NextCursor != "" || calls != 4 {
		t.Fatalf("terminal page: %+v %v calls=%d", page, err, calls)
	}
}

func TestRESTPageRejectsChangedCursorBeforeRequest(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; t.Error("invalid cursor dispatched") }))
	defer server.Close()
	client := New(Options{BaseURL: server.URL})
	for _, cursor := range []string{
		"https://other.invalid/repos/example/project/issues?per_page=1&state=all&sort=updated&direction=desc&page=2",
		"/repos/example/other/issues?per_page=1&state=all&sort=updated&direction=desc&page=2",
		"/repos/example/project/issues?per_page=1&state=closed&sort=updated&direction=desc&page=2",
		"/repos/example/project/issues?per_page=1&state=all&sort=updated&direction=desc&page=2&page=3",
		"/repos/example/project/issues?per_page=1&state=all&sort=updated&direction=desc&page=2&labels=hidden",
	} {
		_, err := client.ReadRESTPage(context.Background(), RESTPageRequest{Owner: "example", Repo: "project", Family: "issues", PerPage: 1, Cursor: cursor}, nil)
		if err == nil {
			t.Errorf("accepted cursor %s", cursor)
		}
	}
	if calls != 0 {
		t.Fatal(calls)
	}
}

func TestRESTPageResumesPullDetails(t *testing.T) {
	for _, detail := range []struct{ family, resource, field string }{
		{"pull_file", "files", "patch"},
		{"pull_commit", "commits", "commit"},
	} {
		t.Run(detail.family, func(t *testing.T) {
			path := "/repos/example/project/pulls/7/" + detail.resource
			full := strings.Repeat("provider content λ\n", 1000)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query()
				if r.URL.Path != path || query.Get("per_page") != "1" {
					t.Errorf("unexpected request: %s", r.URL)
					http.Error(w, "unexpected request", http.StatusBadRequest)
					return
				}
				if query.Get("page") == "" {
					w.Header().Set("Link", "<"+path+`?per_page=1&page=2>; rel="next"`)
					_ = json.NewEncoder(w).Encode([]map[string]any{{detail.field: "first"}})
					return
				}
				if query.Get("page") != "2" {
					t.Errorf("unexpected resume position: %s", r.URL)
				}
				_ = json.NewEncoder(w).Encode([]map[string]any{{detail.field: full}})
			}))
			defer server.Close()

			ctx := context.Background()
			request := RESTPageRequest{Owner: "example", Repo: "project", Family: detail.family, Number: 7, PerPage: 1}
			client := New(Options{BaseURL: server.URL})
			first, err := client.ReadRESTPage(ctx, request, nil)
			if err != nil || first.NextCursor == "" || len(first.Rows) != 1 || first.Rows[0][detail.field] != "first" {
				t.Fatalf("invalid first page: %v", err)
			}
			request.Cursor = first.NextCursor
			client = New(Options{BaseURL: server.URL})
			last, err := client.ReadRESTPage(ctx, request, nil)
			if err != nil || last.NextCursor != "" || len(last.Rows) != 1 || last.Rows[0][detail.field] != full {
				t.Fatalf("invalid terminal page: %v", err)
			}

			request.Number++
			if _, err := client.ReadRESTPage(ctx, request, nil); err == nil || !strings.Contains(err.Error(), "cursor changed resource or query") {
				t.Fatalf("accepted cursor from another pull request: %v", err)
			}
		})
	}
}

func TestRESTPageRejectsNonAdvancingCursor(t *testing.T) {
	const path = "/repos/example/project/issues/7/comments"
	for _, tc := range []struct {
		name, current, next string
		advances            bool
	}{
		{name: "implicit first page", next: "page=1&per_page=20"},
		{name: "same numbered page", current: "per_page=20&page=3", next: "page=3&per_page=20"},
		{name: "earlier numbered page", current: "per_page=20&page=3", next: "per_page=20&page=2"},
		{name: "same opaque cursor", current: "per_page=20&after=a%2Fb", next: "after=a%2fb&per_page=20"},
		{name: "later numbered page", current: "per_page=20&page=3", next: "page=4&per_page=20", advances: true},
		{name: "different opaque cursor", current: "per_page=20&after=a%2Fb", next: "after=a%2Fa&per_page=20", advances: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				want := tc.current
				if want == "" {
					want = "per_page=20"
				}
				if r.URL.Path != path || r.URL.RawQuery != want {
					t.Errorf("request = %s, want %s?%s", r.URL, path, want)
				}
				w.Header().Set("Link", fmt.Sprintf("<%s?%s>; rel=\"next\"", path, tc.next))
				fmt.Fprint(w, `[{"id":1}]`)
			}))
			defer server.Close()

			client := New(Options{BaseURL: server.URL})
			request := RESTPageRequest{Owner: "example", Repo: "project", Family: "issue_comment", Number: 7, PerPage: 20}
			if tc.current != "" {
				request.Cursor = path + "?" + tc.current
			}
			page, err := client.ReadRESTPage(context.Background(), request, nil)
			if tc.advances {
				if err != nil || page.NextCursor != path+"?"+tc.next || len(page.Rows) != 1 {
					t.Fatalf("advanced page = %+v, err = %v", page, err)
				}
			} else if err == nil || page.NextCursor != "" || len(page.Rows) != 0 {
				t.Fatalf("returned rows or cursor from stalled page: %+v, err = %v", page, err)
			}
		})
	}
}

func TestRESTPageDoesNotRestartAfterExternalProgress(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(424)
		w.Write([]byte(oversizedRejection))
	}))
	defer server.Close()
	client, _ := NewOctopool(server.URL, "fixture", "fixture", "example/project")
	_, err := client.ReadRESTPage(context.Background(), RESTPageRequest{Owner: "example", Repo: "project", Family: "issue_comment", Number: 7, PerPage: 100, Cursor: "/repos/example/project/issues/7/comments?per_page=100&page=2"}, nil)
	var oversized *octopoolResponseTooLargeError
	if !errors.As(err, &oversized) || calls != 1 {
		t.Fatalf("unexpected resize/retry: %v calls=%d", err, calls)
	}
}

func TestRESTPageDecodeBounds(t *testing.T) {
	for _, body := range []string{"null", `[{"id":1}] {}`, strings.Repeat(" ", MaxRESTPageBytes+1), `[` + strings.TrimSuffix(strings.Repeat(`{},`, 101), ",") + `]`} {
		if _, err := decodeRESTPage(strings.NewReader(body)); err == nil {
			t.Fatal("invalid page accepted")
		}
	}
}
