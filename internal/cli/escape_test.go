package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/openclaw/gitcrawl/internal/store"
)

func TestTUITextShowsControlCharactersAsCodes(t *testing.T) {
	if got, want := renderTitleText("one\a\ntwo\u009b\u2028 שלום"), `one\u0007 two\u009b\u2028 שלום`; got != want {
		t.Fatalf("title = %q, want %q", got, want)
	}
	if got, want := labelsFromJSON(`[{"name":"bug\u0007"}]`), `bug\u0007`; got != want {
		t.Fatalf("labels = %q, want %q", got, want)
	}
	if got, want := strings.Join(markdownLines("one\r\ntwo\u009b", 80), "|"), `one|two\u009b`; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
}

func TestTextOutputShowsControlCharactersAsCodes(t *testing.T) {
	title := "ti\atle\x1b[1m\u009b\x7f 👋🏽 שלום"
	titleText := `ti\u0007tle\u001b[1m\u009b\u007f 👋🏽 שלום`

	var out bytes.Buffer
	app := New()
	app.Stdout = &out
	payload := map[string]any{"title": title}
	if err := app.writeOutput("threads", payload, true); err != nil {
		t.Fatal(err)
	}
	formatted, ok := strings.CutPrefix(out.String(), "threads\n")
	if !ok || !strings.Contains(formatted, titleText) {
		t.Fatalf("text output = %q", out.String())
	}
	var decoded map[string]string
	if err := json.Unmarshal([]byte(formatted), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["title"] != title {
		t.Fatalf("title = %q, want %q", decoded["title"], title)
	}

	out.Reset()
	app.format = FormatLog
	if err := app.writeOutput("threads", "one\ntwo\a", true); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), "threads=one\\u000atwo\\u0007\n"; got != want {
		t.Fatalf("log output = %q, want %q", got, want)
	}

	out.Reset()
	app.format = FormatText
	report := clustersReport{Repository: "a/b", Clusters: []store.ClusterDetail{{Cluster: store.ClusterSummary{ID: 1, Title: title + "\n## 2. more"}}}}
	if err := app.writeClustersReport(report); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "\n## 1. "+titleText+` \#\# 2. more`+"\n") {
		t.Fatalf("cluster report = %q", out.String())
	}
}
