package codeindex

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestScanIndexesTrackedTextAndSkipsUnsafeContent(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	writeFile(t, filepath.Join(root, "cmd", "main.go"), "package main\n")
	writeFile(t, filepath.Join(root, "README.md"), "readme")
	writeFile(t, filepath.Join(root, "large.txt"), "0123456789")
	if err := os.WriteFile(filepath.Join(root, "binary.dat"), []byte{'a', 0, 'b'}, 0o600); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	if err := os.Symlink("README.md", filepath.Join(root, "linked.md")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	runGit(t, root, "add", ".")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "seed")

	result, err := Scan(ctx, Options{Path: root, MaxFileBytes: 8, MaxFiles: 10})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if result.GitSHA == "" || result.WorktreeDirty {
		t.Fatalf("snapshot metadata = %#v", result)
	}
	if result.FilesSeen != 5 || result.FilesIndexed != 1 || result.SkippedLarge != 2 || result.SkippedBinary != 1 || result.SkippedNonRegular != 1 {
		t.Fatalf("scan stats = %#v", result)
	}
	if got := result.Documents[0]; got.Path != "README.md" || got.Language != "md" || got.ContentHash == "" {
		t.Fatalf("document = %#v", got)
	}

	writeFile(t, filepath.Join(root, "README.md"), "# Dirty\n")
	result, err = Scan(ctx, Options{Path: root, MaxFileBytes: 1024, MaxFiles: 10})
	if err != nil {
		t.Fatalf("dirty scan: %v", err)
	}
	if !result.WorktreeDirty {
		t.Fatal("dirty worktree was not reported")
	}
	want := []string{"# Dirty\n", "package main\n", "0123456789"}
	if len(result.Documents) != len(want) {
		t.Fatalf("dirty documents = %#v", result.Documents)
	}
	for i, doc := range result.Documents {
		if doc.Text != want[i] || doc.ContentHash != fmt.Sprintf("%x", sha256.Sum256([]byte(want[i]))) {
			t.Fatalf("document %q changed after reading later files", doc.Path)
		}
	}
}

func TestScanPreservesCheckoutWhitespace(t *testing.T) {
	source, sha := commitFixture(t)
	sibling := filepath.Join(t.TempDir(), "checkout")
	root := sibling + "\u00a0"
	runGit(t, source, "clone", "--no-hardlinks", source, sibling)
	runGit(t, source, "clone", "--no-hardlinks", source, root)
	writeFile(t, filepath.Join(sibling, "before.txt"), "other checkout")
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	want, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{root, sub} {
		got, err := Scan(t.Context(), Options{Path: path})
		if err != nil {
			t.Fatal(err)
		}
		if got.SourceRoot != want || got.GitSHA != sha || got.WorktreeDirty || got.FilesIndexed != 2 {
			t.Errorf("scan %q selected %q, dirty=%t, files=%d", path, got.SourceRoot, got.WorktreeDirty, got.FilesIndexed)
		}
	}
}

func TestScanUsesSelectedCheckoutInsideGitHook(t *testing.T) {
	root, _ := commitFixture(t)
	other, _ := commitFixture(t)
	writeFile(t, filepath.Join(other, "before.txt"), "other checkout")
	t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
	t.Setenv("GIT_WORK_TREE", other)
	t.Setenv("GIT_INDEX_FILE", filepath.Join(other, ".git", "absent-index"))
	t.Setenv("GIT_REFERENCE_BACKEND", "unavailable")
	t.Setenv("GIT_REF_STORAGE_FORMAT", "unavailable")
	t.Setenv("GIT_OBJECT_STORAGE_FORMAT", "unavailable")
	got, err := Scan(t.Context(), Options{Path: root})
	if err != nil {
		t.Fatal(err)
	}
	if got.WorktreeDirty || got.FilesIndexed != 2 {
		t.Fatalf("scan selected %q, dirty=%t, files=%d", got.SourceRoot, got.WorktreeDirty, got.FilesIndexed)
	}
}

func TestScanUsesCheckoutFileModeSetting(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not track executable permission bits")
	}
	root, _ := commitFixture(t)
	runGit(t, root, "config", "core.fileMode", "true")
	if err := os.Chmod(filepath.Join(root, "before.txt"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.fileMode")
	t.Setenv("GIT_CONFIG_VALUE_0", "false")
	t.Setenv("GIT_CONFIG_PARAMETERS", "'core.fileMode=false'")
	t.Setenv("GIT_ATTR_SOURCE", "missing-tree")
	got, err := Scan(t.Context(), Options{Path: root})
	if err != nil || !got.WorktreeDirty {
		t.Fatalf("mode change missed, dirty=%t, err=%v", got.WorktreeDirty, err)
	}
}

func TestScanRejectsFileLimit(t *testing.T) {
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	writeFile(t, filepath.Join(root, "a.txt"), "a")
	writeFile(t, filepath.Join(root, "b.txt"), "b")
	runGit(t, root, "add", ".")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "seed")

	if _, err := Scan(context.Background(), Options{Path: root, MaxFiles: 1}); err == nil {
		t.Fatal("file limit unexpectedly accepted")
	}
	if _, err := Scan(context.Background(), Options{Path: root, MaxTotalBytes: 1}); err == nil {
		t.Fatal("total byte limit unexpectedly accepted")
	}
}

func TestScanRejectsNonRepository(t *testing.T) {
	if _, err := Scan(context.Background(), Options{Path: t.TempDir()}); err == nil {
		t.Fatal("non-repository scan unexpectedly succeeded")
	}
}

func TestScanRejectsRepositoryWithoutCommit(t *testing.T) {
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	if _, err := Scan(context.Background(), Options{Path: root}); err == nil {
		t.Fatal("repository without HEAD unexpectedly succeeded")
	}
}

func TestScanDefaultsToCurrentDirectory(t *testing.T) {
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	writeFile(t, filepath.Join(root, "README.md"), "readme")
	runGit(t, root, "add", ".")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "seed")
	previous, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(root); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	defer os.Chdir(previous)

	result, err := Scan(context.Background(), Options{})
	if err != nil {
		t.Fatalf("scan current directory: %v", err)
	}
	if result.FilesIndexed != 1 || result.Documents[0].Path != "README.md" {
		t.Fatalf("scan result = %#v", result)
	}
}

func TestScanSkipsTrackedFilesMissingFromWorktree(t *testing.T) {
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	writeFile(t, filepath.Join(root, "present.txt"), "present")
	writeFile(t, filepath.Join(root, "deleted.txt"), "deleted")
	runGit(t, root, "add", ".")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "seed")
	if err := os.Remove(filepath.Join(root, "deleted.txt")); err != nil {
		t.Fatalf("remove tracked file: %v", err)
	}

	result, err := Scan(context.Background(), Options{Path: root})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !result.WorktreeDirty || result.FilesSeen != 2 || result.FilesIndexed != 1 || result.SkippedMissing != 1 {
		t.Fatalf("scan stats = %#v", result)
	}
	if got := result.Documents[0].Path; got != "present.txt" {
		t.Fatalf("indexed path = %q", got)
	}
}

func TestScanSkipsTrackedPathsEscapingThroughSymlinkedDirectory(t *testing.T) {
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	trackedDir := filepath.Join(root, "vendor")
	writeFile(t, filepath.Join(trackedDir, "config.txt"), "tracked")
	runGit(t, root, "add", ".")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "seed")

	external := t.TempDir()
	writeFile(t, filepath.Join(external, "config.txt"), "external secret")
	if err := os.RemoveAll(trackedDir); err != nil {
		t.Fatalf("remove tracked directory: %v", err)
	}
	if err := os.Symlink(external, trackedDir); err != nil {
		t.Fatalf("replace tracked directory with symlink: %v", err)
	}

	result, err := Scan(context.Background(), Options{Path: root})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if result.FilesSeen != 1 || result.FilesIndexed != 0 || result.SkippedOutsideRoot != 1 {
		t.Fatalf("scan stats = %#v", result)
	}
}

func TestReadFileAtMostBoundsBytesRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "growing.txt")
	writeFile(t, path, "0123456789")
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open root: %v", err)
	}
	defer root.Close()
	var buf bytes.Buffer
	data, tooLarge, err := readFileAtMost(root, "growing.txt", 4, &buf)
	if err != nil {
		t.Fatalf("read bounded file: %v", err)
	}
	if !tooLarge || data != nil {
		t.Fatalf("bounded read = %q, tooLarge=%v", data, tooLarge)
	}
	buf.Grow(int(2*DefaultMaxFileBytes + 1))
	writeFile(t, filepath.Join(dir, "short.txt"), "abcd")
	data, tooLarge, err = readFileAtMost(root, "short.txt", 4, &buf)
	if err != nil || tooLarge || string(data) != "abcd" {
		t.Fatalf("exact bound after overflow = %q, tooLarge=%v, err=%v", data, tooLarge, err)
	}
	if int64(buf.Cap()) > 2*DefaultMaxFileBytes {
		t.Fatalf("retained oversized buffer: %d bytes", buf.Cap())
	}
	if _, _, err := readFileAtMost(root, "missing.txt", 4, &buf); !os.IsNotExist(err) {
		t.Fatalf("missing bounded read error = %v", err)
	}
}

func TestScanSkipsGitlinkReplacedByRegularFile(t *testing.T) {
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	writeFile(t, filepath.Join(root, "README.md"), "readme")
	runGit(t, root, "add", ".")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "seed")
	head, err := gitText(context.Background(), root, "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("head: %v", err)
	}
	runGit(t, root, "update-index", "--add", "--cacheinfo", "160000", head, "submodule")
	runGit(t, root, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "add gitlink")
	writeFile(t, filepath.Join(root, "submodule"), "not tracked blob content")

	result, err := Scan(context.Background(), Options{Path: root})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if result.FilesSeen != 2 || result.FilesIndexed != 1 || result.SkippedNonRegular != 1 {
		t.Fatalf("scan stats = %#v", result)
	}
	if result.Documents[0].Path != "README.md" {
		t.Fatalf("documents = %#v", result.Documents)
	}
}

func TestPathAndLanguageClassification(t *testing.T) {
	for _, path := range []string{"", "..", "../outside", "/absolute"} {
		if safeRelativePath(path) {
			t.Fatalf("unsafe path accepted: %q", path)
		}
	}
	for path, want := range map[string]string{
		"Dockerfile": "dockerfile",
		"Makefile":   "makefile",
		"LICENSE":    "text",
		"main.GO":    "go",
	} {
		if got := languageForPath(path); got != want {
			t.Fatalf("languageForPath(%q) = %q, want %q", path, got, want)
		}
	}
}

func BenchmarkScanTrackedFiles(b *testing.B) {
	for _, count := range []int{128, 256} {
		b.Run(fmt.Sprintf("files=%d", count), func(b *testing.B) {
			root := b.TempDir()
			runGit(b, root, "init", "-b", "main")
			want := make([]Document, count)
			for i := range want {
				name := fmt.Sprintf("file-%03d.txt", i)
				body := strings.Repeat(name+"\n", 5000)
				writeFile(b, filepath.Join(root, name), body)
				want[i] = Document{
					Path: name, Language: "txt", Text: body, ByteSize: int64(len(body)),
					ContentHash: fmt.Sprintf("%x", sha256.Sum256([]byte(body))),
				}
			}
			runGit(b, root, "add", ".")
			runGit(b, root, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "commit", "-m", "seed")
			sha, err := gitText(b.Context(), root, "rev-parse", "HEAD")
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(count) * want[0].ByteSize)
			b.ReportAllocs()
			for b.Loop() {
				result, err := Scan(b.Context(), Options{Path: root})
				if err != nil || result.WorktreeDirty || result.GitSHA != sha || len(result.Documents) != count {
					b.Fatalf("scan returned %d documents at %s, dirty=%t, err=%v", len(result.Documents), result.GitSHA, result.WorktreeDirty, err)
				}
				for i, doc := range result.Documents {
					if doc != want[i] {
						b.Fatalf("document %d differs", i)
					}
				}
			}
		})
	}
}

func writeFile(t testing.TB, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func runGit(t testing.TB, dir string, args ...string) {
	t.Helper()
	if _, err := gitBytes(context.Background(), dir, args...); err != nil {
		t.Fatal(err)
	}
}
