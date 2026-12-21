package documents

import (
	"strings"
	"testing"

	"github.com/openclaw/gitcrawl/internal/store"
)

func TestBuildIncludesTitleBodyAndLabels(t *testing.T) {
	doc := BuildWithContext(store.Thread{
		ID:         12,
		Title:      "Download stalls",
		Body:       "Large downloads hang near the end.",
		LabelsJSON: `[{"name":"downloads"},{"name":" "},{"name":" bug "}]`,
		UpdatedAt:  "2026-04-26T00:00:00Z",
	}, []store.Comment{{AuthorLogin: "vincentkoc", Body: "same failure here"}}, nil, nil)
	if doc.ThreadID != 12 {
		t.Fatalf("thread id: got %d want 12", doc.ThreadID)
	}
	if !strings.Contains(doc.RawText, "Labels: downloads, bug") {
		t.Fatalf("raw text missing labels: %q", doc.RawText)
	}
	if !strings.Contains(doc.RawText, "vincentkoc: same failure here") {
		t.Fatalf("raw text missing comment: %q", doc.RawText)
	}
	if doc.DedupeText != "download stalls large downloads hang near the end. downloads bug same failure here" {
		t.Fatalf("dedupe text: %q", doc.DedupeText)
	}
}

func TestBuildToleratesBadLabelJSON(t *testing.T) {
	doc := BuildWithContext(store.Thread{Title: "A", LabelsJSON: `nope`}, nil, nil, nil)
	if doc.DedupeText != "a" {
		t.Fatalf("dedupe text: %q", doc.DedupeText)
	}
}

func TestBuildSupportsLegacyStringLabels(t *testing.T) {
	doc := BuildWithContext(store.Thread{Title: "A", LabelsJSON: `["help wanted", " ", " bug "]`}, nil, nil, nil)
	if doc.RawText != "# A\n\nLabels: help wanted, bug" {
		t.Fatalf("raw text: %q", doc.RawText)
	}
	if doc.DedupeText != "a help wanted bug" {
		t.Fatalf("dedupe text: %q", doc.DedupeText)
	}
}

func TestBuildIncludesPullRequestPathsAndCommitSubjects(t *testing.T) {
	doc := BuildWithContext(
		store.Thread{ID: 8, Title: "Refresh cache", LabelsJSON: "[]"},
		nil,
		[]store.PullRequestFile{
			{Path: "internal/cache/store.go"},
			{Path: "docs/cache.md", PreviousPath: "docs/old-cache.md"},
		},
		[]store.PullRequestCommit{
			{Message: "fix: refresh manifest cache\n\nLong body"},
			{Message: "test: cover stale entries"},
		},
	)
	for _, want := range []string{"Changed files:", "internal/cache/store.go", "docs/old-cache.md", "Commits:", "fix: refresh manifest cache"} {
		if !strings.Contains(doc.RawText, want) {
			t.Fatalf("raw text missing %q: %s", want, doc.RawText)
		}
	}
	if strings.Contains(doc.RawText, "Long body") {
		t.Fatalf("commit body leaked into document: %s", doc.RawText)
	}
	if !strings.Contains(doc.DedupeText, "internal/cache/store.go") || !strings.Contains(doc.DedupeText, "test: cover stale entries") {
		t.Fatalf("dedupe text missing pull context: %s", doc.DedupeText)
	}
}
