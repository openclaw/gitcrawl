package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
)

// A bare cache supplies immutable objects only. An authenticated organization
// grant and native head observation authorize the turn. The orgcode engine
// independently verifies each Git hash and the normal publisher rechecks head
// and authority before updating the archive.
type orgGitCache struct {
	dir    string
	turn   context.Context
	stats  *orgCodeTransfer
	batch  *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
}
type orgGitCacheReceipt struct{ Source, ID, Name, Node, Commit, Tree string }

func openOrgGitCache(ctx context.Context, root string, repo gh.OrgRepository, head gh.OrgCodeHead, stats *orgCodeTransfer) (*orgGitCache, error) {
	if !orgCacheOID(head.Commit) || !orgCacheOID(head.Tree) {
		return nil, errors.New("invalid cache Git head")
	}
	dir := filepath.Join(filepath.Dir(root), "org-code-git-v1", strconv.FormatInt(repo.ID, 10), head.Commit+".git")
	st, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("unsafe organization object cache")
	}
	f, err := os.Open(filepath.Join(dir, "gitcrawl-fetch.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var r orgGitCacheReceipt
	if err = json.NewDecoder(io.LimitReader(f, 4096)).Decode(&r); err != nil {
		return nil, err
	}
	if r.Source != "managed-github-public-git" || r.ID != strconv.FormatInt(repo.ID, 10) || r.Name != repo.FullName || r.Node != repo.NodeID {
		return nil, errors.New("organization object cache identity mismatch")
	}
	if r.Commit != head.Commit || r.Tree != head.Tree {
		return nil, nil
	}
	cache := &orgGitCache{dir: dir, turn: ctx, stats: stats}
	b, err := cache.output(ctx, 100, "rev-parse", "--verify", head.Commit+"^{tree}")
	if err != nil || strings.TrimSpace(string(b)) != head.Tree {
		return nil, errors.New("object cache commit tree mismatch")
	}
	return cache, nil
}

func orgCacheOID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && s == strings.ToLower(s)
}

func (g *orgGitCache) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"--no-replace-objects", "--git-dir", g.dir}, args...)...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C", "GIT_NO_LAZY_FETCH=1", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ALLOW_PROTOCOL=", "GIT_TERMINAL_PROMPT=0"}
	return cmd
}

func (g *orgGitCache) output(ctx context.Context, limit int64, args ...string) ([]byte, error) {
	cmd := g.command(ctx, args...)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	b, err := io.ReadAll(io.LimitReader(out, limit+1))
	if err != nil || int64(len(b)) > limit {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, errors.New("bounded Git object output exceeded")
	}
	if err = cmd.Wait(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return b, nil
}

func (g *orgGitCache) FetchTree(ctx context.Context, sha string) ([]orgcode.Entry, error) {
	if !orgCacheOID(sha) {
		return nil, errors.New("invalid Git tree object name")
	}
	b, err := g.output(ctx, 8<<20, "ls-tree", "-lz", sha)
	if err != nil {
		return nil, err
	}
	var result []orgcode.Entry
	for len(b) > 0 {
		row, rest, ok := bytes.Cut(b, []byte{0})
		if !ok {
			return nil, errors.New("truncated Git tree entry")
		}
		b = rest
		header, name, ok := bytes.Cut(row, []byte{'\t'})
		parts := bytes.Fields(header)
		if !ok || len(parts) != 4 || len(result) >= 65536 {
			return nil, errors.New("invalid Git tree entry")
		}
		entry := orgcode.Entry{Name: string(name), Mode: string(parts[0]), Type: string(parts[1]), SHA: string(parts[2])}
		if entry.Type == "blob" {
			entry.Size, err = strconv.ParseInt(string(parts[3]), 10, 64)
			if err != nil || entry.Size < 0 {
				return nil, errors.New("invalid Git blob size")
			}
		}
		result = append(result, entry)
	}
	g.stats.CacheTrees++
	return result, nil
}

func (g *orgGitCache) FetchBlob(ctx context.Context, sha string, n int64) ([]byte, error) {
	if !orgCacheOID(sha) || n < 0 || n > 8<<20 {
		return nil, errors.New("invalid Git blob request")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if g.batch == nil {
		cmd := g.command(g.turn, "cat-file", "--batch")
		in, err := cmd.StdinPipe()
		if err != nil {
			return nil, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			_ = in.Close()
			return nil, err
		}
		if err = cmd.Start(); err != nil {
			_ = in.Close()
			return nil, err
		}
		g.batch = cmd
		g.stdin = in
		g.stdout = bufio.NewReader(out)
	}
	proc := g.batch.Process
	stop := context.AfterFunc(ctx, func() { _ = proc.Kill() })
	defer stop()
	check := func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if _, err := fmt.Fprintln(g.stdin, sha); err != nil {
		return nil, check(err)
	}
	header, err := g.stdout.ReadSlice('\n')
	if err != nil {
		return nil, check(err)
	}
	if string(header) != fmt.Sprintf("%s blob %d\n", sha, n) {
		_ = proc.Kill()
		return nil, check(errors.New("Git blob type, identity or size mismatch"))
	}
	data := make([]byte, n+1)
	if _, err := io.ReadFull(g.stdout, data); err != nil {
		return nil, check(err)
	}
	if data[n] != '\n' {
		return nil, errors.New("invalid Git batch delimiter")
	}
	g.stats.CacheBlobs++
	g.stats.CacheBytes += n
	return data[:n], nil
}

func (g *orgGitCache) close() {
	if g.stdin != nil {
		_ = g.stdin.Close()
	}
	if g.batch != nil {
		_ = g.batch.Wait()
	}
}
