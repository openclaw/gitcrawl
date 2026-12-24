package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
)

func TestPageCacheRevalidatesAcrossClients(t *testing.T) {
	requests, conditional := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("ETag", `"one"`)
		if r.Header.Get("If-None-Match") == `"one"` {
			conditional++
			w.WriteHeader(http.StatusNotModified)
			return
		}
		_ = json.NewEncoder(w).Encode([]map[string]any{{"id": "9007199254740993", "number": 1}})
	}))
	defer server.Close()
	dir := t.TempDir()
	for i := 0; i < 2; i++ {
		client := New(Options{BaseURL: server.URL, Token: "fixture-credential", PageCacheDir: dir})
		rows, err := client.ListRepositoryIssues(context.Background(), "o", "r", ListIssuesOptions{}, nil)
		if err != nil || len(rows) != 1 || rows[0]["id"] != "9007199254740993" {
			t.Fatalf("rows=%v error=%v", rows, err)
		}
	}
	if requests != 2 || conditional != 1 {
		t.Fatalf("requests=%d conditional=%d", requests, conditional)
	}
}

func TestPageCachePartitionsAndRefreshes(t *testing.T) {
	conditional := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/repos/o/r/issues" && r.URL.Path != "/api/v3/repos/o/r/issues/1/comments" {
			t.Errorf("unexpected API path %q", r.URL.Path)
		}
		if r.Header.Get("If-None-Match") != "" {
			conditional++
		}
		w.Header().Set("ETag", `"same"`)
		_, _ = io.WriteString(w, `[{"number":1}]`)
	}))
	defer server.Close()
	dir := t.TempDir()
	apiURL := server.URL + "/api/v3"
	for _, options := range []Options{
		{Token: "one"}, {Token: "two"}, {Token: "one", ForceRefresh: true}, {},
	} {
		options.BaseURL, options.PageCacheDir = apiURL, dir
		_, err := New(options).ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{}, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if conditional != 0 {
		t.Fatalf("cross-credential or forced validation: %d", conditional)
	}
	client := New(Options{BaseURL: apiURL, Token: "one", PageCacheDir: dir})
	for _, state := range []string{"closed", "open"} {
		_, err := client.ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{State: state}, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if conditional != 1 {
		t.Fatalf("URL partition failed: %d", conditional)
	}
	for i := 0; i < 2; i++ {
		if _, err := client.ListIssueComments(t.Context(), "o", "r", 1, nil); err != nil {
			t.Fatal(err)
		}
	}
	if conditional != 1 {
		t.Fatalf("child list sent a cache validator: conditional requests=%d", conditional)
	}
}

func TestPageCacheKeepsPaginationAndNewBodies(t *testing.T) {
	version, conditional := 1, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		if page == "" {
			page = "1"
		}
		etag := fmt.Sprintf(`"%d-%s"`, version, page)
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			conditional++
			w.WriteHeader(304)
			return
		}
		if page == "1" {
			w.Header().Set("Link", `</repos/o/r/issues?state=open&page=2>; rel="next"`)
		}
		fmt.Fprintf(w, "[ {\"number\": %s, \"title\": \"version %d\"} ]\n", page, version)
	}))
	defer server.Close()
	client := New(Options{BaseURL: server.URL, Token: "one", PageCacheDir: t.TempDir()})
	for _, v := range []int{1, 1, 2, 2} {
		version = v
		rows, err := client.ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{}, nil)
		if err != nil || len(rows) != 2 {
			t.Fatalf("rows=%v err=%v", rows, err)
		}
		wantTitle := fmt.Sprintf("version %d", v)
		for i, number := range []json.Number{"1", "2"} {
			if rows[i]["number"] != number || rows[i]["title"] != wantTitle {
				t.Fatalf("version %d, page %s: got %v", v, number, rows[i])
			}
		}
	}
	if conditional != 4 {
		t.Fatalf("conditional requests=%d", conditional)
	}
}

func TestPageCacheReplaysInterruptedResponse(t *testing.T) {
	const page = `[{"number":1}]`
	path := filepath.Join(t.TempDir(), "page.json")
	response := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(io.MultiReader(strings.NewReader(page), iotest.ErrReader(io.ErrUnexpectedEOF))),
	}
	response.Header.Set("ETag", `"page"`)
	captureCachedPage(path, response)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if !errors.Is(err, io.ErrUnexpectedEOF) || string(body) != page {
		t.Fatalf("body=%q err=%v", body, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("interrupted response cache file: %v", err)
	}
}

func TestPageCacheCorruptionRecoversUnconditionally(t *testing.T) {
	conditional := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") != "" {
			conditional++
		}
		w.Header().Set("ETag", `"one"`)
		_, _ = io.WriteString(w, `[{"number":1}]`)
	}))
	defer server.Close()
	dir := t.TempDir()
	client := New(Options{BaseURL: server.URL, Token: "one", PageCacheDir: dir})
	_, err := client.ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*", "*.json"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("paths=%v err=%v", paths, err)
	}
	if err := os.WriteFile(paths[0], []byte(`{"body":"bad"}`), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = client.ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{}, nil)
	if err != nil || conditional != 0 {
		t.Fatalf("conditional=%d err=%v", conditional, err)
	}
	info, err := os.Stat(paths[0])
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("cache must be private: %v %v", info, err)
	}
}

func TestPageCacheUnsolicited304RetriesOnce(t *testing.T) {
	for _, always := range []bool{false, true} {
		calls := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if calls == 1 || always {
				w.WriteHeader(304)
				return
			}
			_, _ = io.WriteString(w, `[]`)
		}))
		client := New(Options{BaseURL: server.URL, Token: "one", PageCacheDir: t.TempDir()})
		_, err := client.ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{}, nil)
		server.Close()
		if calls != 2 || (err != nil) != always {
			t.Fatalf("always=%v calls=%d err=%v", always, calls, err)
		}
	}
}

func TestPageCacheUnavailableDirectoryAndLastModified(t *testing.T) {
	modified := "Wed, 01 Dec 2026 00:00:00 GMT"
	calls, conditional := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Last-Modified", modified)
		if r.Header.Get("If-Modified-Since") == modified {
			conditional++
			w.WriteHeader(304)
			return
		}
		_, _ = io.WriteString(w, `[]`)
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{file, t.TempDir()} {
		client := New(Options{BaseURL: server.URL, Token: "one", PageCacheDir: dir})
		for i := 0; i < 2; i++ {
			if _, err := client.ListRepositoryIssues(t.Context(), "o", "r", ListIssuesOptions{}, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	if calls != 4 || conditional != 1 {
		t.Fatalf("calls=%d conditional=%d", calls, conditional)
	}
}
