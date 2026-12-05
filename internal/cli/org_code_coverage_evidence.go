package cli

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"time"
	"unicode"

	"github.com/openclaw/gitcrawl/internal/codeindex"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
)

func coverageHex(s string, n int) bool {
	if len(s) != n || strings.ToLower(s) != s {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil
}
func coverageHead(h gh.OrgCodeHead) bool {
	if h.Empty {
		return h.Branch == "" && h.Tree == "" && h.Commit == ""
	}
	b := h.Branch
	if b == "" || len(b) > 1024 || b == "@" || strings.HasSuffix(b, ".") || strings.Contains(b, "..") || strings.Contains(b, "@{") || strings.ContainsAny(b, " ~^:?*[\\") || strings.IndexFunc(b, unicode.IsControl) >= 0 {
		return false
	}
	for _, p := range strings.Split(b, "/") {
		if p == "" || strings.HasPrefix(p, ".") || strings.HasSuffix(p, ".lock") {
			return false
		}
	}
	n := len(h.Commit)
	return (n == 40 || n == 64) && coverageHex(h.Commit, n) && coverageHex(h.Tree, n)
}

type coverageSnapshot struct {
	id               int64
	root, sha, stamp string
	dirty, files     int
	bytes            int64
}

func coverageEvidence(ctx context.Context, tx *sql.Tx, g orgPublicSnapshot, r *coverageRepo, now time.Time, docsLeft *int) error {
	var p orgCodeProgress
	hasP, e := coverageState(ctx, tx, "org_code_progress_v1:"+r.ID, coverageRecordBytes, &p)
	if e != nil {
		return e
	}
	var a store.OrgCodeReceipt
	hasA, e := coverageState(ctx, tx, store.OrgCodeManifestPrefix+r.ID, coverageRecordBytes, &a)
	if e != nil {
		return e
	}
	var u store.OrgCodeUnborn
	hasU, e := coverageState(ctx, tx, store.OrgCodeUnbornPrefix+r.ID, coverageRecordBytes, &u)
	if e != nil {
		return e
	}
	if hasA && hasU {
		return errCoverage
	}
	var s coverageSnapshot
	e = tx.QueryRowContext(ctx, `SELECT id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at FROM code_snapshots WHERE repo_id=? AND source_root NOT IN ('gitcrawl:staged-v1','gitcrawl:retired-v1') ORDER BY indexed_at DESC,id DESC LIMIT 1`, r.LocalID).Scan(&s.id, &s.root, &s.sha, &s.dirty, &s.files, &s.bytes, &s.stamp)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	hasSnap := e == nil
	r.Status = "unobserved"
	if hasSnap {
		r.Status = "legacy_only"
	}
	if hasP {
		if p.Repository != r.orgBinding || p.Observed.IsZero() || p.Observed.After(now) || !coverageHead(p.Head) {
			return errCoverage
		}
		r.Observed = p.Observed.UTC().Format(time.RFC3339Nano)
		r.ProgressAt = r.Observed
		r.Head = &p.Head
		r.Progress = p.Status
		r.NextCheck = formatOptionalTime(p.NextCheck)
		switch p.Status {
		case "incumbent_head_observed":
			if !store.IsIncumbentOrgCodeRepo(r.ID) {
				return errCoverage
			}
			if !hasSnap {
				r.Status = "pending"
			}
		case "empty_repository":
			if !p.Head.Empty {
				return errCoverage
			}
			r.Status = "pending" // Explicit unborn publication is separate.
		case "accepted", "unchanged":
			if p.Head.Empty || (!hasA && !hasU) {
				return errCoverage
			}
		case "staging", "ready", "disk_pressure", "cache_pressure", "policy_limit":
			if p.Head.Empty {
				return errCoverage
			}
			r.Status = p.Status
		default:
			// Transient provider errors are not durable evidence of denial. A
			// withdrawn grant has no per-repository status in this report.
			return errCoverage
		}
	}
	bound := func(org, oid, id, node, full, gen string, local int64) bool {
		return org == g.OrgLogin && oid == g.OrgID && id == r.ID && node == r.Node && full == r.Name && local == r.LocalID && coverageID(gen) > 0 && coverageID(gen) <= coverageID(g.Generation)
	}
	var source time.Time
	var acceptedHead gh.OrgCodeHead
	var status string
	if hasU {
		source, e = time.Parse(time.RFC3339Nano, u.SourceTime)
		if e != nil || source.IsZero() || source.After(now) || hasSnap || u.Status != "unborn" || u.Schema != "gitcrawl.org-code-unborn.v1" || !bound(u.OrgLogin, u.OrgID, u.GitHubRepoID, u.NodeID, u.FullName, u.GrantGeneration, u.RepoID) {
			return errCoverage
		}
		// Unborn means no code rows, not merely the absence of a snapshot.
		var orphan bool
		if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM code_documents d WHERE d.repo_id=? AND NOT EXISTS(SELECT 1 FROM code_snapshots s WHERE s.id=d.snapshot_id AND s.repo_id=d.repo_id AND s.source_root IN ('gitcrawl:staged-v1','gitcrawl:retired-v1')))`, r.LocalID).Scan(&orphan); e != nil {
			return e
		}
		if orphan {
			return errCoverage
		}
		r.Unborn = &u
		acceptedHead.Empty = true
		status = "unborn"
	} else if hasA {
		source, e = time.Parse(time.RFC3339Nano, a.SourceTime)
		at, ae := time.Parse(time.RFC3339Nano, a.AcceptedAt)
		acceptedHead = gh.OrgCodeHead{Branch: a.Branch, Commit: a.Commit, Tree: a.Tree}
		status = a.Status
		incumbent := store.IsIncumbentOrgCodeRepo(r.ID) && r.Name == "openclaw/openclaw" && hasP && p.Status == "incumbent_head_observed" && a.Branch == "main"
		// The incumbent native producer has its own already-qualified 1 GiB policy.
		maxBytes := orgcode.PreparedLimits().MaxTotalBytes
		maxFiles := orgcode.PreparedLimits().MaxFiles
		if incumbent {
			maxBytes = 1 << 30
			maxFiles = codeindex.DefaultMaxFiles
			if !filepath.IsAbs(s.root) || filepath.Clean(s.root) != s.root {
				return errCoverage
			}
		}
		if e != nil || ae != nil || source.IsZero() || source.After(now) || at.IsZero() || at.After(now) || at.Before(source) || !bound(a.OrgLogin, a.OrgID, a.GitHubRepoID, a.NodeID, a.FullName, a.GrantGeneration, a.RepoID) || a.Schema != "gitcrawl.org-code-manifest.v1" || !coverageHead(acceptedHead) || !coverageHex(a.ManifestSHA256, 64) || a.SkippedLarge < 0 || a.SkippedNonRegular < 0 || a.SkippedBinary < 0 || a.FilesIndexed < 0 || a.FilesIndexed > maxFiles || a.BytesIndexed < 0 || a.BytesIndexed > maxBytes {
			return errCoverage
		}
		if (a.FilesIndexed == 0 && (status != "complete_empty" || a.BytesIndexed != 0 || a.ManifestSHA256 != orgcode.DigestSeed())) || (a.FilesIndexed > 0 && (status != "complete" || a.ManifestSHA256 == orgcode.DigestSeed())) {
			return errCoverage
		}
		snapAt, se := time.Parse(time.RFC3339Nano, s.stamp)
		if store.IsIncumbentOrgCodeRepo(r.ID) && (!incumbent || source.After(p.Observed)) {
			return errCoverage
		}
		if !hasSnap || se != nil || snapAt.IsZero() || snapAt.After(at) || s.id != a.SnapshotID || s.id <= 0 || s.sha != a.Commit || s.dirty != 0 || s.files != a.FilesIndexed || s.bytes != a.BytesIndexed || s.root == "" || (!incumbent && (s.root != "github:"+r.ID+"/"+a.Tree || s.stamp != a.AcceptedAt)) {
			return errCoverage
		}
		// Cheap consistency check in addition to the atomically sealed receipt. Read
		// only tuple metadata; the publisher owns object/digest verification, not this reader.
		sealed, e := store.VerifyOrgCodePageSeal(ctx, tx, a)
		if e != nil {
			return e
		}
		if a.FilesIndexed+1 > *docsLeft || (!incumbent && (a.FilesIndexed > codeindex.DefaultMaxFiles || a.BytesIndexed > codeindex.DefaultMaxTotalBytes)) {
			// The no-payload count uses the snapshot/path index. The sealed
			// publisher validated each owner, byte total, object and digest.
			if !sealed {
				return errors.New("coverage metadata bound exceeded without verified immutable page seal")
			}
			var count int
			if e = tx.QueryRowContext(ctx, "select count(*) from code_documents where snapshot_id=?", s.id).Scan(&count); e != nil {
				return e
			}
			if count != a.FilesIndexed {
				return errCoverage
			}
		} else {
			*docsLeft -= a.FilesIndexed + 1
			var count int
			var bytes int64
			var bad bool
			e = tx.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(byte_size),0),coalesce(max(repo_id<>? OR byte_size<0 OR byte_size>?),0) FROM (SELECT repo_id,byte_size FROM code_documents WHERE snapshot_id=? LIMIT ?)`, r.LocalID, codeindex.DefaultMaxFileBytes, s.id, a.FilesIndexed+1).Scan(&count, &bytes, &bad)
			if e != nil {
				return e
			}
			if bad || count != a.FilesIndexed || bytes != a.BytesIndexed {
				return errCoverage
			}
		}
		r.Accepted = &a
		r.SnapshotAt = s.stamp
	} else {
		return nil
	}
	if !hasP || source.After(p.Observed) {
		r.Observed = source.UTC().Format(time.RFC3339Nano)
		r.Head = &acceptedHead
		r.Status = status
		return nil
	}
	if acceptedHead == p.Head {
		r.Status = status
		return nil
	}
	if source.Equal(p.Observed) || (!acceptedHead.Empty && !p.Head.Empty && acceptedHead.Commit == p.Head.Commit && acceptedHead.Tree != p.Head.Tree) || p.Status == "accepted" || p.Status == "unchanged" {
		return errCoverage
	}
	// A valid older accepted receipt remains visible, but cannot complete a
	// different more recently observed default head.
	if p.Status == "incumbent_head_observed" {
		r.Status = "pending"
	}
	return nil
}
