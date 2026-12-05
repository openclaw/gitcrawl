//go:build native_code_overlay

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/openclaw/gitcrawl/internal/codeindex"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
)

func main() {
	if e := codeRun(os.Args[1:]); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}

type codeCoreProgress struct {
	Through          string `json:"through"`
	ObservedAt       string `json:"observed_at"`
	CoverageComplete bool   `json:"coverage_complete"`
	throughTime      time.Time
	observedTime     time.Time
}

// Code comes from the captured Git commit, not from issue/PR evidence. Require
// recent successful discovery progress, while retaining any incomplete coverage
// and retry obligations. Recheck after settlement before opening the writer.
func readCodeCoreProgress(ctx context.Context, s *store.Store, now time.Time) (codeCoreProgress, error) {
	var p codeCoreProgress
	var complete int
	var baseline string
	source := "analytics_coverage"
	var markerExists int
	if err := s.DB().QueryRowContext(ctx, "select count(*) from sqlite_schema where type='table' and name='record_efficiency_state'").Scan(&markerExists); err != nil {
		return p, err
	}
	if markerExists != 0 {
		var version int
		err := s.DB().QueryRowContext(ctx, "select version from record_efficiency_state where id=1").Scan(&version)
		if err != nil && err != sql.ErrNoRows {
			return p, err
		}
		if err == nil {
			if version != 1 {
				return p, fmt.Errorf("unsupported record efficiency version %d", version)
			}
			source = "analytics_coverage_current"
		}
	}
	err := s.DB().QueryRowContext(ctx, `SELECT through,observed_at,complete,
		coalesce((SELECT value FROM analytics_collection_state
		WHERE name='core_baseline_verified:openclaw/openclaw'),'')
		FROM `+source+` WHERE repository='openclaw/openclaw'`).Scan(
		&p.Through, &p.ObservedAt, &complete, &baseline)
	if err != nil {
		return p, fmt.Errorf("core progress receipt required: %w", err)
	}
	p.throughTime, err = time.Parse(time.RFC3339Nano, p.Through)
	if err != nil {
		return p, fmt.Errorf("invalid core progress frontier: %w", err)
	}
	p.observedTime, err = time.Parse(time.RFC3339Nano, p.ObservedAt)
	if err != nil {
		return p, fmt.Errorf("invalid core progress observation: %w", err)
	}
	if baseline != "1" || (complete != 0 && complete != 1) ||
		p.throughTime.After(p.observedTime) || p.observedTime.After(now) ||
		now.Sub(p.throughTime) > 5*time.Minute || now.Sub(p.observedTime) > 5*time.Minute {
		return p, fmt.Errorf("verified baseline and core progress within5m required before code handoff")
	}
	p.CoverageComplete = complete == 1
	return p, nil
}

func codeRun(args []string) error {
	fs := flag.NewFlagSet("code-index", flag.ContinueOnError)
	db := fs.String("db", "", "H database")
	source := fs.String("source", "", "owned Git object repository")
	commit := fs.String("commit", "", "full immutable commit ID")
	bridge := fs.Bool("org-manifest", false, "adopt the authorized default head into the common organization manifest")
	scanOnly := fs.Bool("scan-only", false, "read immutable source without opening H")
	manifest := fs.String("manifest", "", "optional new metadata manifest file")
	upstream := fs.String("upstream-receipt", "", "captured official-main receipt")
	gate := fs.String("commit-gate", "", "one-shot private gate file")
	headHelper := fs.String("head-helper", "", "managed native GitHub installation helper for the incumbent")
	writeLimit := fs.Duration("write-timeout", 90*time.Second, "atomic write deadline")
	if e := fs.Parse(args); e != nil {
		return e
	}
	if *source == "" || *commit == "" || (!*scanOnly && (*db == "" || *gate == "" || *upstream == "")) {
		return fmt.Errorf("source/commit and live db/commit-gate/upstream-receipt required")
	}
	if *writeLimit <= 0 || *writeLimit > 2*time.Minute {
		return fmt.Errorf("write-timeout must be positive and <=2m")
	}
	var fresh *store.NativeIncumbentHead

	if *bridge && !*scanOnly && *headHelper != "" {
		// Capture the independent App-bound root as close as possible to the
		// controller's verified official-main Git fetch, before the corpus scan.
		verify, finish := context.WithTimeout(context.Background(), 12*time.Second)
		var e error
		fresh, e = observeIncumbent(verify, *db, *headHelper)
		finish()
		if e != nil {
			return deferManagedCapture(*upstream, *source, *commit, gh.OrgRetryAt(e, time.Now()))
		}
	}
	started := time.Now().UTC()
	scanCtx, done := context.WithTimeout(context.Background(), 45*time.Second)
	result, e := codeindex.ScanCommit(scanCtx, codeindex.Options{Path: *source, MaxFileBytes: 524288, MaxTotalBytes: 1 << 30, MaxFiles: 100000}, *commit)
	done()
	if e != nil {
		return e
	}
	var captured map[string]any
	if *upstream != "" {
		b, e := os.ReadFile(*upstream)
		if e != nil {
			return e
		}
		if e = json.Unmarshal(b, &captured); e != nil {
			return e
		}
		if captured["format"] != "gitcrawl.code-upstream.v1" || captured["repository_url"] != "https://github.com/openclaw/openclaw.git" || captured["branch"] != "main" || captured["commit"] != result.GitSHA || captured["git_dir"] != result.SourceRoot {
			return fmt.Errorf("captured upstream source binding differs")
		}
		captured["receipt_sha256"] = store.NativeSHA256(b)
	}
	type documentMeta struct {
		Path     string `json:"path"`
		Language string `json:"language"`
		Hash     string `json:"sha256"`
		Bytes    int64  `json:"bytes"`
	}
	if *manifest != "" {
		entries := make([]documentMeta, 0, len(result.Documents))
		for _, d := range result.Documents {
			entries = append(entries, documentMeta{d.Path, d.Language, d.ContentHash, d.ByteSize})
		}
		raw, e := json.Marshal(entries)
		if e != nil {
			return e
		}
		f, e := os.OpenFile(*manifest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return e
		}
		_, e = f.Write(raw)
		if e == nil {
			e = f.Sync()
		}
		ce := f.Close()
		if e != nil {
			return e
		}
		if ce != nil {
			return ce
		}
	}
	if *scanOnly {
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"format": "gitcrawl.code-scan.v1", "git_sha": result.GitSHA, "source_root": result.SourceRoot, "tracked_dirty": result.WorktreeDirty, "documents": result.FilesIndexed, "text_bytes": result.BytesIndexed, "skip_counts": map[string]int{"binary": result.SkippedBinary, "large": result.SkippedLarge, "nonregular": result.SkippedNonRegular}, "database_writes": false, "scanned_at": time.Now().UTC()})
	}
	var members orgcode.Receipt
	var tree string
	var notReady string

	if *bridge {
		members, e = nativeManifest(result)
		if e != nil {
			notReady = e.Error()
		}
		tree, _ = captured["tree"].(string)
	}
	readCtx, done := context.WithTimeout(context.Background(), 15*time.Second)
	ro, e := store.OpenReadOnly(readCtx, *db)
	if e != nil {
		done()
		return e
	}
	if e = ro.NativeCodeWriterReady(readCtx); e != nil {
		ro.Close()
		done()
		return e
	}
	preparedProgress, e := readCodeCoreProgress(readCtx, ro, time.Now().UTC())
	if e != nil {
		ro.Close()
		done()
		return e
	}
	repo, e := ro.RepositoryByFullName(readCtx, "openclaw/openclaw")
	if e != nil {
		ro.Close()
		done()
		return e
	}
	if *bridge && !store.IsIncumbentOrgCodeRepo(repo.GitHubRepoID) {
		ro.Close()
		done()
		return fmt.Errorf("code owner repository ID differs from reserved incumbent")
	}
	snap := store.CodeSnapshot{RepoID: repo.ID, SourceRoot: result.SourceRoot, GitSHA: result.GitSHA, WorktreeDirty: result.WorktreeDirty, FileCount: result.FilesIndexed, ByteCount: result.BytesIndexed, IndexedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	docs := make([]store.CodeDocument, 0, len(result.Documents))
	type meta struct {
		Path, Language, Hash string
		Bytes                int64
	}
	metas := []meta{}
	for _, d := range result.Documents {
		docs = append(docs, store.CodeDocument{RepoID: repo.ID, Path: d.Path, Language: d.Language, ContentHash: d.ContentHash, Text: d.Text, ByteSize: d.ByteSize, UpdatedAt: snap.IndexedAt})
		metas = append(metas, meta{d.Path, d.Language, d.ContentHash, d.ByteSize})
	}
	sort.Slice(metas, func(i, j int) bool { return metas[i].Path < metas[j].Path })
	material, _ := json.Marshal(struct {
		Root, SHA string
		Dirty     bool
		Documents []meta
	}{snap.SourceRoot, snap.GitSHA, snap.WorktreeDirty, metas})
	digest := store.NativeSHA256(material)
	var id int64
	var same bool
	var candidate store.OrgCodeReceipt
	var grantExpiry string
	var current bool
	e = ro.WithTx(readCtx, func(tx *store.Store) error {
		var err error
		id, same, err = tx.NativeCodeSnapshotMatches(readCtx, snap, docs)
		if err == nil && *bridge && notReady == "" {
			candidate, err = tx.NativeManifestPlanVerified(readCtx, repo, snap, tree, members, fresh)
			if err != nil {
				notReady = err.Error()
				return nil
			}
			var grantRaw string
			grantRaw, err = tx.AnalyticsState(readCtx, "org_watch_public_v1:openclaw")
			if err != nil {
				return err
			}
			var stamped struct {
				Generation string `json:"generation"`
				Expiry     string `json:"expires_at"`
			}
			if json.Unmarshal([]byte(grantRaw), &stamped) != nil || stamped.Generation != candidate.GrantGeneration || stamped.Expiry == "" {
				return errors.New("candidate grant receipt changed within preparation")
			}
			grantExpiry = stamped.Expiry
			current, err = tx.NativeManifestCurrent(readCtx, id, candidate)
		}
		return err
	})
	closeErr := ro.Close()
	done()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	output := map[string]any{"format": "gitcrawl.code-producer.v1", "upstream": captured, "phase": "prepared", "started_at": started, "scanned_at": time.Now().UTC(), "git_sha": snap.GitSHA, "tracked_dirty": snap.WorktreeDirty, "source_root": snap.SourceRoot, "documents": len(docs), "text_bytes": snap.ByteCount, "content_digest": digest, "unchanged": same, "snapshot_id": id, "skip_counts": map[string]int{"binary": result.SkippedBinary, "large": result.SkippedLarge, "nonregular": result.SkippedNonRegular, "missing": result.SkippedMissing, "outside": result.SkippedOutsideRoot}}
	output["core_progress_at_prepare"] = preparedProgress
	if *bridge {
		if candidate.Schema != "" {
			output["org_manifest_grant_generation"] = candidate.GrantGeneration
			output["org_manifest_grant_expires_at"] = grantExpiry
		}
		output["org_manifest_owner"] = "native-code"
		output["org_manifest_repository_id"] = repo.GitHubRepoID
		output["org_manifest_current"] = same && current
		if notReady != "" {
			output["org_manifest_deferred"] = notReady
		}
	}
	if *bridge && candidate.Schema == "" {

		output["phase"] = "deferred"
		output["archive_mutated"] = false
		return json.NewEncoder(os.Stdout).Encode(output)
	}
	if same && (!*bridge || current) {
		output["phase"] = "unchanged"
		return json.NewEncoder(os.Stdout).Encode(output)
	}
	info, e := os.Stat(*db)
	if e != nil {
		return e
	}
	identity := info.Sys().(*syscall.Stat_t)
	output["source_device"] = fmt.Sprint(identity.Dev)
	output["source_inode"] = fmt.Sprint(identity.Ino)
	if e = json.NewEncoder(os.Stdout).Encode(output); e != nil {
		return e
	}
	// Gate is created by the reviewed owner wrapper only after ordinary settlement.
	parent := os.Getppid()
	until := time.Now().Add(60 * time.Second)
	for {
		if os.Getppid() != parent {
			return fmt.Errorf("owner wrapper exited before commit")
		}
		if time.Now().After(until) {
			return fmt.Errorf("commit gate timed out")
		}
		b, err := os.ReadFile(*gate)
		if err == nil {
			if strings.TrimSpace(string(b)) != digest {
				return fmt.Errorf("commit gate digest mismatch")
			}
			break
		}
		if !os.IsNotExist(err) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	lock, e := os.OpenFile(filepath.Join(filepath.Dir(*db), "runner.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return fmt.Errorf("native owner lock busy: %w", e)
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	now, e := os.Stat(*db)
	if e != nil {
		return e
	}
	currentFile := now.Sys().(*syscall.Stat_t)
	if currentFile.Dev != identity.Dev || currentFile.Ino != identity.Ino {
		return fmt.Errorf("source file replaced after scan")
	}
	ctx, finish := context.WithTimeout(context.Background(), *writeLimit)
	defer finish()
	probe, e := store.OpenReadOnly(ctx, *db)
	if e != nil {
		return e
	}
	e = probe.NativeCodeWriterReady(ctx)
	var commitProgress codeCoreProgress
	if e == nil {
		commitProgress, e = readCodeCoreProgress(ctx, probe, time.Now().UTC())
	}
	probe.Close()
	if e != nil {
		return e
	}
	if commitProgress.throughTime.Before(preparedProgress.throughTime) || commitProgress.observedTime.Before(preparedProgress.observedTime) {
		return fmt.Errorf("core progress regressed after preparation")
	}
	output["core_progress_at_commit"] = commitProgress
	st, e := store.OpenNativeProducerWriter(ctx, *db)
	if e != nil {
		return e
	}
	defer st.Close()
	actualRepo, e := st.RepositoryByFullName(ctx, "openclaw/openclaw")
	if e != nil {
		return e
	}
	if actualRepo.ID != repo.ID || actualRepo.GitHubRepoID != repo.GitHubRepoID {
		return fmt.Errorf("native repository identity changed")
	}
	commitStart := time.Now()
	if *bridge {
		var accepted *store.OrgCodeReceipt
		id, same, accepted, e = st.NativeManifestCommitVerified(ctx, actualRepo, snap, docs, tree, members, candidate, fresh)
		if errors.Is(e, store.ErrNativeManifestDeferred) {
			output["phase"] = "deferred"
			output["archive_mutated"] = false
			output["org_manifest_current"] = false
			output["org_manifest_deferred"] = "source authority changed before atomic publication"
			return json.NewEncoder(os.Stdout).Encode(output)
		}
		if e != nil {
			return e
		}
		if accepted != nil {
			output["org_manifest"] = accepted
			output["org_manifest_current"] = true
		} else if !current {
			output["org_manifest_deferred"] = "no matching grant and head at commit"
		}
	} else {
		id, same, e = st.NativeCodeSnapshotMatches(ctx, snap, docs)
		if e != nil {
			return e
		}
		commitStart = time.Now()
		if !same {
			id, e = st.ReplaceCodeSnapshot(ctx, snap, docs)
			if e != nil {
				return e
			}
		}
	}
	output["phase"] = "committed"
	output["unchanged"] = same
	output["snapshot_id"] = id
	output["write_seconds"] = time.Since(commitStart).Seconds()
	output["finished_at"] = time.Now().UTC()
	output["documents"] = len(docs)
	return json.NewEncoder(os.Stdout).Encode(output)
}
