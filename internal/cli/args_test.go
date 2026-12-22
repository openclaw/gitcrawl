package cli

import (
	"bytes"
	"flag"
	"io"
	"slices"
	"strings"
	"testing"
)

func TestParseCommandArgs(t *testing.T) {
	fs := flag.NewFlagSet("search", flag.ContinueOnError)
	limit := fs.Int("limit", 0, "")
	repo := fs.String("R", "", "")
	query := fs.String("query", "", "")
	jsonOut := fs.Bool("json", false, "")
	args := []string{"first", "-R", "demo/one", "--query=--help", "--limit=5", "--", "--json", "--help", "-R", "last"}
	if err := parseCommandArgs(fs, args); err != nil {
		t.Fatal(err)
	}
	if *limit != 5 || *repo != "demo/one" || *query != "--help" || *jsonOut || !slices.Equal(fs.Args(), []string{"first", "--json", "--help", "-R", "last"}) {
		t.Fatalf("limit=%d repo=%q query=%q json=%v args=%q", *limit, *repo, *query, *jsonOut, fs.Args())
	}
}

func TestRegisteredArguments(t *testing.T) {
	argumentHome(t)
	a := New()
	a.Stdout, a.Stderr = io.Discard, io.Discard
	var root gitcrawlRootArgs
	sets := map[string]*flag.FlagSet{"": root.flags()}
	for path, run := range a.commands() {
		if path == "version" || path == "gh" {
			continue
		}
		err := run(t.Context(), []string{"--help"})
		help, ok := err.(*flagHelp)
		if !ok {
			t.Fatalf("%s bypassed argument parsing: %v", path, err)
		}
		sets[path] = help.FlagSet
	}
	var flags, values, cases int
	for path, fs := range sets {
		check := func(want int, contains string, suffix ...string) {
			t.Helper()
			cases++
			args := append(strings.Fields(path), suffix...)
			var out bytes.Buffer
			app := New()
			app.Stdout, app.Stderr = &out, io.Discard
			err := app.Run(t.Context(), args)
			if ExitCode(err) != want || (want == 2 && (!strings.Contains(err.Error(), contains) || out.Len() != 0)) ||
				(want == 0 && (!strings.Contains(out.String(), "Usage:") || !strings.Contains(out.String(), contains))) {
				t.Fatalf("%q: want exit %d and %q, got %v, %.100s", args, want, contains, err, out.String())
			}
		}
		topic := "gitcrawl " + path
		if path == "cluster-explain" {
			topic = "gitcrawl cluster-detail"
		}
		for _, blank := range []string{"", " \t"} {
			check(2, "", blank)
			if path != "" {
				check(2, "positional", "--", blank)
			}
		}
		fs.VisitAll(func(f *flag.Flag) {
			flags++
			option := "--" + f.Name
			if len(f.Name) == 1 {
				option = "-" + f.Name
			}
			for _, help := range []string{"--help", "-h"} {
				check(0, topic, option, help)
				check(0, topic, option+"=", help)
			}
			clear := path == "configure" && option == "--embed-base-url"
			if !clear {
				check(2, option, option+"=")
			}
			check(2, option, option+"= \t")
			if b, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && b.IsBoolFlag() {
				return
			}
			values++
			check(2, option, option)
			check(2, option, option, "--json")
			check(2, option, option, "--")
			check(2, option, option+"=\u2003", option, "next")
			check(2, option, option, " \t")
			if !clear {
				check(2, option, option, "")
			}
		})
	}
	t.Logf("%d flag sets, %d flags (%d value options), %d cases", len(sets), flags, values, cases)
}

func TestArgumentHelp(t *testing.T) {
	dir := argumentHome(t)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--config", "--help", "init"}, "gitcrawl init"},
		{[]string{"--version", "-h", "version"}, "gitcrawl version"},
		{[]string{"--format=invalid", "--help", "search", "prs"}, "gitcrawl search prs"},
		{[]string{"--config", "", "remote", "login", "--endpoint", "-h"}, "gitcrawl remote login"},
		{[]string{"--github-token-command", "unused", "delivery", "cycle", "--db", "--help"}, "gitcrawl delivery cycle"},
		{[]string{"--config", "init", "search", "issues", "query", "-R", "demo/one", "--help"}, "gitcrawl search issues"},
		{[]string{"search", "--query", "issues", "-h"}, "gitcrawl search owner/repo"},
		{[]string{"help", "portable", "export"}, "gitcrawl portable export"},
		{[]string{"help", "code", "index"}, "gitcrawl code index owner/repo"},
		{[]string{"remote", "login", "--help"}, "gitcrawl remote login [endpoint]"},
		{[]string{"search", "pr", "-h"}, "gitcrawl search pr [query] -R owner/repo"},
		{[]string{"--help", "unknown"}, "Global flags:"},
	} {
		var out bytes.Buffer
		a := New()
		a.Stdout = &out
		if err := a.Run(t.Context(), tc.args); err != nil || !strings.Contains(out.String(), tc.want) || a.configPath != "" {
			t.Errorf("%q: want help for %s, got %v, %.100s", tc.args, tc.want, err, out.String())
		}
	}
	for _, args := range [][]string{{"help", "remote", ""}, {"help", "search", "issues", "  "}, {"--format", "bogus"}, {"delivery", "private-input"}} {
		a := New()
		var out bytes.Buffer
		a.Stdout, a.Stderr = &out, &out
		if err := a.Run(t.Context(), args); ExitCode(err) != 2 || out.Len() != 0 || strings.Contains(err.Error(), "private-input") {
			t.Errorf("unexpected error or output for %q", args)
		}
	}
	if len(argumentFiles(t, dir)) != 0 {
		t.Fatal("help created files")
	}
}

func TestArgumentValues(t *testing.T) {
	argumentHome(t)
	a := New()
	var out bytes.Buffer
	a.Stdout = &out
	if err := a.Run(t.Context(), []string{"--config=-fixture.toml", "configure", "--summary-model=--help", "--embed-base-url=", "--json"}); err != nil || !strings.Contains(out.String(), `"summary_model": "--help"`) {
		t.Fatalf("inline value or endpoint clear rejected: %v, %s", err, out.String())
	}
	for _, args := range [][]string{{"init", "--db", "--json"}, {"--config", "-path", "version"}} {
		if err := a.Run(t.Context(), args); ExitCode(err) != 2 || !strings.Contains(err.Error(), "=value") || !strings.Contains(err.Error(), "after --") {
			t.Errorf("missing dash guidance for %q: %v", args, err)
		}
	}
	out.Reset()
	if err := a.RunClusterReader(t.Context(), []string{"--config", "", "clusters", "demo/one", "--limit", "-h"}); err != nil || !strings.Contains(out.String(), "gitcrawl clusters") {
		t.Fatalf("cluster reader help: %v, %.100s", err, out.String())
	}
}
