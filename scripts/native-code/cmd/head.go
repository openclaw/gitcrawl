package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/openclaw/gitcrawl/internal/cli"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"

	"net/http"
	"os"

	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func observeIncumbent(ctx context.Context, archive, helper string) (*store.NativeIncumbentHead, error) {
	if !filepath.IsAbs(helper) || filepath.Base(helper) != "with-token" {
		return nil, errors.New("invalid managed source helper")
	}
	info, e := os.Lstat(helper)
	if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 {
		return nil, errors.New("unsafe managed source helper")
	}
	st, e := os.Stat(archive)
	if e != nil || !st.Mode().IsRegular() {
		return nil, errors.New("regular incumbent archive required")
	}
	s, e := store.OpenOrgGrantReader(ctx, archive)
	if e != nil {
		return nil, e
	}
	defer s.Close()
	verifyArchive := func() bool { current, e := os.Stat(archive); return e == nil && os.SameFile(st, current) }
	if !verifyArchive() {
		return nil, errors.New("incumbent source replaced during open")
	}
	repo, e := s.RepositoryByFullName(ctx, "openclaw/openclaw")
	if e != nil {
		return nil, e
	}
	oid, node, generation, e := s.NativeIncumbentAuthority(ctx, repo)
	if e != nil {
		return nil, e
	}
	id, e := strconv.ParseInt(repo.GitHubRepoID, 10, 64)
	if e != nil {
		return nil, e
	}
	org, e := strconv.ParseInt(oid, 10, 64)
	if e != nil {
		return nil, e
	}
	bound := gh.OrgRepository{ID: id, NodeID: node, FullName: repo.FullName}
	check := func(c context.Context, which gh.OrgRepository) error {
		o, n, g, e := s.NativeIncumbentAuthority(c, repo)
		physical, se := os.Stat(archive)
		if e != nil || se != nil || !os.SameFile(st, physical) || g != generation || which != bound || o != oid || n != node {
			return gh.ErrOrgCodeGrant
		}
		return nil
	}
	if e = check(ctx, bound); e != nil {
		return nil, e
	}
	provider, e := cli.ManagedGitHubTokenProvider(helper)
	if e != nil {
		return nil, errors.New("invalid managed installation source")
	}
	token, e := provider(ctx)
	if e != nil || !verifyArchive() {
		return nil, errors.New("managed head source unavailable")
	}
	if !strings.HasPrefix(token, "ghs_") || len(token) < 20 || strings.ContainsAny(token, " \t\n\r\x00") {
		return nil, errors.New("invalid managed GitHub installation credential")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	client := gh.New(gh.Options{BaseURL: "https://api.github.com", TokenProvider: func(c context.Context) (string, error) {
		if e := c.Err(); e != nil {
			return "", e
		}
		return token, nil
	}, RateLimitReserve: 100, HTTPClient: &http.Client{Transport: transport}}).OrgExpansionClient()
	ctx = gh.WithOrgCodeGrant(gh.WithOrgID(ctx, org), check)
	at := time.Now().UTC()
	v, e := client.OrgCodeHead(ctx, bound)
	if e != nil {
		return nil, e
	}
	if v.Empty || v.Branch != "main" {
		return nil, errors.New("managed GitHub main head not confirmed")
	}
	return &store.NativeIncumbentHead{Archive: st, GrantGeneration: generation, OrgID: oid, ProviderID: repo.GitHubRepoID, Node: node, Name: repo.FullName, Branch: v.Branch, Commit: v.Commit, Tree: v.Tree, Observed: at}, nil
}

func deferManagedCapture(proofFile, source, commit string, retry time.Time) error {
	b, e := os.ReadFile(proofFile)
	if e != nil {
		return e
	}
	var captured map[string]any
	canonical, e := filepath.EvalSymlinks(source)
	if e != nil {
		return e
	}
	if json.Unmarshal(b, &captured) != nil || captured["format"] != "gitcrawl.code-upstream.v1" || captured["repository_url"] != "https://github.com/openclaw/openclaw.git" || captured["branch"] != "main" || captured["commit"] != commit || captured["git_dir"] != canonical {
		return errors.New("unbound declined native source acquisition")
	}
	captured["receipt_sha256"] = store.NativeSHA256(b)
	result := map[string]any{"format": "gitcrawl.code-producer.v1", "phase": "deferred", "source_scanned": false, "archive_mutated": false, "git_sha": commit, "source_root": canonical, "upstream": captured, "org_manifest_current": false, "org_manifest_deferred": "managed public default head unavailable; prior source retained"}
	if !retry.IsZero() {
		result["org_manifest_retry_at"] = retry.UTC().Format(time.RFC3339Nano)
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
