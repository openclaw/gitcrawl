package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/openclaw/gitcrawl/internal/codeindex"
	"github.com/openclaw/gitcrawl/internal/orgcode"
)

const (
	OrgCodeStageRoot   = "gitcrawl:staged-v1"
	OrgCodeRetiredRoot = "gitcrawl:retired-v1"
	orgCodePageKey     = "org_code_page_v1:"
	orgCodePageRows    = 512
	orgCodePageBytes   = 4 << 20
)

type orgPageState struct {
	FirstObserved time.Time `json:",omitempty"`
	RepoID        int64
	Cookie        int64
	Head          orgcode.Head
	Manifest      string
	Snapshot      int64
	After, Digest string
	Files         int
	Bytes         int64
}
type OrgCodeReadPage func(context.Context, string, int, func(orgcode.Member) error) error
type OrgPageResult struct {
	Ready, Published bool
	Files            int
	Bytes            int64
}

var errPageFull = errors.New("local page byte boundary")

func (s *Store) pageState(ctx context.Context, key string) (orgPageState, string, error) {
	var p orgPageState
	raw, e := s.AnalyticsState(ctx, key)
	if e != nil || raw == "" {
		return p, raw, e
	}
	if e = orgCodeDecode(raw, &p); e != nil || p.Snapshot <= 0 || !orgCodeHex(p.Digest, 64) || !orgCodeHex(p.Manifest, 64) || p.Files < 0 || p.Bytes < 0 {
		return p, raw, errors.New("invalid native file page checkpoint")
	}
	return p, raw, nil
}

var ErrOrgCodePageMoved = errors.New("file page checkpoint moved")

func pageSameHead(a, b orgcode.Head) bool { return a == b }
func (s *Store) checkPageGeneration(ctx context.Context, r OrgCodeReceipt, want string) error {
	gen, _, e := s.checkOrgCodeAuthority(ctx, r, time.Now())
	if e != nil {
		return e
	}
	if gen != want {
		return errors.New("public grant changed during file publication")
	}
	return ctx.Err()
}
func (s *Store) priorPageReceipt(ctx context.Context, r OrgCodeReceipt) (OrgCodeReceipt, bool, error) {
	var p OrgCodeReceipt
	found, e := s.readOrgCodeRecord(ctx, OrgCodeManifestPrefix+r.GitHubRepoID, &p)
	if e != nil || !found {
		return p, found, e
	}
	if p.Schema != orgCodeReceiptSchema || p.GitHubRepoID != r.GitHubRepoID || p.NodeID != r.NodeID || p.FullName != r.FullName || p.RepoID != r.RepoID || p.OrgID != r.OrgID || p.OrgLogin != r.OrgLogin || p.SnapshotID <= 0 {
		return p, false, errors.New("prior code manifest owner differs")
	}
	prior, e := time.Parse(time.RFC3339Nano, p.SourceTime)
	at, ae := time.Parse(time.RFC3339Nano, r.SourceTime)
	published, pe := time.Parse(time.RFC3339Nano, p.AcceptedAt)
	want := "complete"
	if p.FilesIndexed == 0 {
		want = "complete_empty"
	}
	if e != nil || ae != nil || pe != nil || published.Before(prior) || p.Status != want || !orgCodePositiveID(p.GrantGeneration) || !orgCodeHex(p.ManifestSHA256, 64) || p.FilesIndexed < 0 || p.BytesIndexed < 0 || p.SkippedBinary < 0 || p.SkippedLarge < 0 || p.SkippedNonRegular < 0 || at.Before(prior) || ((p.Commit != r.Commit || p.Branch != r.Branch) && !at.After(prior)) {
		return p, false, errors.New("invalid prior manifest or stale prepared head observation")
	}
	if _, _, has, e := s.priorOrgCodeUnborn(ctx, r); e != nil || has {
		return p, false, errors.New("conflicting or invalid unborn marker")
	}
	snap, e := s.latestCodeSnapshotHeader(ctx, r.RepoID)
	if e != nil || snap.ID != p.SnapshotID || snap.RepoID != p.RepoID || snap.SourceRoot != p.sourceRoot() || snap.GitSHA != p.Commit || snap.WorktreeDirty || snap.FileCount != p.FilesIndexed || snap.ByteCount != p.BytesIndexed || snap.IndexedAt != p.AcceptedAt {
		return p, false, errors.New("prior accepted file snapshot not available")
	}
	if p.Tree == r.Tree && (p.ManifestSHA256 != r.ManifestSHA256 || p.FilesIndexed != r.FilesIndexed || p.BytesIndexed != r.BytesIndexed || p.SkippedLarge != r.SkippedLarge || p.SkippedBinary != r.SkippedBinary || p.SkippedNonRegular != r.SkippedNonRegular) {
		return p, false, errors.New("equivocated prepared tree")
	}
	if p.Commit == r.Commit && p.Tree != r.Tree {
		return p, false, errors.New("equivocated prepared commit")
	}
	return p, true, nil
}

func (s *Store) reusableFileReceipt(ctx context.Context, r OrgCodeReceipt) (bool, error) {
	sealed, err := VerifyOrgCodePageSeal(ctx, s.q(), r)
	if errors.Is(err, ErrOrgCodeFileSealStale) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !sealed && (r.FilesIndexed > codeindex.DefaultMaxFiles || r.BytesIndexed > codeindex.DefaultMaxTotalBytes) {
		return false, errors.New("large source receipt has no file seal")
	}
	return true, nil
}

// StageOrgCodePage writes only hidden source rows. Each durable checkpoint
// commits with its member rows. An interrupted or concurrent replay can resume
// only from the exact prior checkpoint. A fresh provider head is required
// separately to promote the finished snapshot.
func (s *Store) StageOrgCodePage(ctx context.Context, p OrgCodePublication, read OrgCodeReadPage) (OrgPageResult, error) {
	if err := s.requireOrgCodePaging(ctx); err != nil {
		return OrgPageResult{}, err
	}
	if err := checkOrgCodeArchiveSpace(s.Path()); err != nil {
		return OrgPageResult{}, err
	}
	var out OrgPageResult
	r, e := p.receipt()
	if e != nil {
		return out, e
	}
	if read == nil || IsIncumbentOrgCodeRepo(r.GitHubRepoID) {
		return out, errors.New("ineligible prepared code publisher")
	}
	generation, expiry, e := s.checkOrgCodeAuthority(ctx, r, time.Now())
	if e != nil {
		return out, e
	}
	bound, cancel := context.WithDeadline(ctx, expiry)
	defer cancel()
	key := orgCodePageKey + r.GitHubRepoID
	cursor, old, e := s.pageState(bound, key)
	if e != nil {
		return out, e
	}
	prior, found, e := s.priorPageReceipt(bound, r)
	if e != nil {
		return out, e
	}
	if found && prior.Commit == r.Commit && prior.Branch == r.Branch {
		reusable, e := s.reusableFileReceipt(bound, prior)
		if e != nil {
			return out, e
		}
		if reusable {
			return OrgPageResult{Ready: true, Published: true, Files: prior.FilesIndexed, Bytes: prior.BytesIndexed}, nil
		}
	}
	cookie, e := s.orgCodeGuardCookie(bound)
	if e != nil {
		return out, e
	}
	previous := cursor
	if old != "" && cursor.RepoID != r.RepoID {
		return out, errors.New("wrong file page owner")
	}
	if old != "" && cursor.Head.Commit == p.Manifest.Head.Commit && (cursor.Head.Tree != p.Manifest.Head.Tree || cursor.Manifest != r.ManifestSHA256) {
		return out, errors.New("inconsistent prepared checkpoint on immutable head")
	}
	replacing := old == "" || !pageSameHead(cursor.Head, p.Manifest.Head) || cursor.Cookie != cookie
	if replacing {
		cursor = orgPageState{FirstObserved: p.SourceTime.UTC(), RepoID: r.RepoID, Cookie: cookie, Head: p.Manifest.Head, Manifest: r.ManifestSHA256, Digest: orgcode.DigestSeed()}
	}
	if cursor.Files > r.FilesIndexed || cursor.Bytes > r.BytesIndexed {
		return out, errors.New("page checkpoint exceeds manifest")
	}
	next := cursor
	page := make([]orgcode.Member, 0, orgCodePageRows)
	var bytesRead int64
	if cursor.Files < r.FilesIndexed {
		e = read(bound, cursor.After, orgCodePageRows, func(m orgcode.Member) error {
			if len(page) > 0 && bytesRead+m.ByteSize > orgCodePageBytes {
				return errPageFull
			}
			if len(page) >= orgCodePageRows || m.ByteSize < 0 || m.ByteSize > codeindex.DefaultMaxFileBytes || m.Path <= next.After || len(m.Path) > 32768 || !utf8.ValidString(m.Path) || m.Path == "." || m.Path == ".." || path.IsAbs(m.Path) || path.Clean(m.Path) != m.Path || strings.HasPrefix(m.Path, "../") || strings.ContainsRune(m.Path, 0) || m.Language == "" || !utf8.ValidString(m.Language) || strings.ContainsRune(m.Language, 0) || !orgCodeHex(m.BlobOID, len(r.Tree)) || !orgCodeHex(m.SHA256, 64) {
				return errors.New("invalid prepared file member")
			}
			if e := verifyOrgMemberBytes(m); e != nil {
				return e
			}
			page = append(page, m)
			bytesRead += m.ByteSize
			next.After = m.Path
			next.Files++
			next.Bytes += m.ByteSize
			next.Digest = orgcode.DigestNext(next.Digest, m)
			return nil
		})
		if e != nil && !errors.Is(e, errPageFull) {
			return out, e
		}
		if len(page) == 0 {
			return out, errors.New("prepared index ended before announced totals")
		}
	}
	ready := next.Files == r.FilesIndexed
	if next.Files > r.FilesIndexed || next.Bytes > r.BytesIndexed || ready && (next.Bytes != r.BytesIndexed || next.Digest != r.ManifestSHA256) {
		return out, errors.New("prepared count/bytes/digest mismatch")
	}
	if !replacing && len(page) == 0 {
		return OrgPageResult{Ready: ready, Files: next.Files, Bytes: next.Bytes}, nil
	}
	if err := checkOrgCodeArchiveSpace(s.Path()); err != nil {
		return out, err
	}
	e = s.withOrgCodePageTx(bound, r.RepoID, func(tx *Store, insideCookie int64) error {
		if err := tx.requireOrgCodePaging(bound); err != nil {
			return err
		}
		if p.ObservedHeadTTL > 0 {
			var state struct {
				Repository struct {
					ID   string `json:"github_repo_id"`
					Node string `json:"node_id"`
					Name string `json:"full_name"`
				}
				Head struct {
					Branch, Commit, Tree string
					Empty                bool
				}
				Status   string
				Observed time.Time
			}
			raw, e := tx.AnalyticsState(bound, "org_code_progress_v1:"+r.GitHubRepoID)
			if e != nil || orgCodeDecode(raw, &state) != nil || state.Repository.ID != r.GitHubRepoID || state.Repository.Node != r.NodeID || state.Repository.Name != r.FullName || state.Head.Empty || state.Head.Commit != r.Commit || state.Head.Tree != r.Tree || state.Head.Branch != r.Branch || state.Observed.Before(p.SourceTime) || state.Observed.After(time.Now()) || time.Since(state.Observed) >= p.ObservedHeadTTL || (state.Status != "staging" && state.Status != "ready") {
				return errors.New("native file observation changed during local staging")
			}
		}
		if cookie != insideCookie {
			return errors.New("source schema changed during file page")
		}
		if e := tx.checkPageGeneration(bound, r, generation); e != nil {
			return e
		}
		raw, e := tx.AnalyticsState(bound, key)
		if e != nil {
			return e
		}
		if raw != old {
			return ErrOrgCodePageMoved
		}
		if _, _, e = tx.priorPageReceipt(bound, r); e != nil {
			return e
		}
		if replacing {
			if old != "" {
				if e := tx.retireStagedSnapshot(bound, r.RepoID, previous.Snapshot); e != nil {
					return e
				}
			}
			e = tx.q().QueryRowContext(bound, `insert into code_snapshots(repo_id,source_root,git_sha,worktree_dirty,file_count,byte_count,indexed_at) values(?,?,?,1,0,0,'') returning id`, r.RepoID, OrgCodeStageRoot, r.Commit).Scan(&next.Snapshot)
			if e != nil {
				return e
			}
		}
		res, e := tx.q().ExecContext(bound, `update code_snapshots set file_count=?,byte_count=? where id=? and repo_id=? and source_root=? and git_sha=? and worktree_dirty=1 and file_count=? and byte_count=?`, next.Files, next.Bytes, next.Snapshot, r.RepoID, OrgCodeStageRoot, r.Commit, cursor.Files, cursor.Bytes)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil || n != 1 {
			return errors.New("file staging snapshot ownership changed")
		}
		stmt, e := tx.q().PrepareContext(bound, `insert into code_documents(snapshot_id,repo_id,path,language,content_hash,text_content,byte_size,updated_at) values(?,?,?,?,?,?,?,?)`)
		if e != nil {
			return e
		}
		defer stmt.Close()
		for _, m := range page {
			if _, e = stmt.ExecContext(bound, next.Snapshot, r.RepoID, m.Path, m.Language, m.SHA256, m.Text, m.ByteSize, r.SourceTime); e != nil {
				return e
			}
		}
		b, e := json.Marshal(next)
		if e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(bound, key, string(b)); e != nil {
			return e
		}
		return tx.checkPageGeneration(bound, r, generation)
	})
	return OrgPageResult{Ready: ready, Files: next.Files, Bytes: next.Bytes}, e
}

func (s *Store) retireStagedSnapshot(ctx context.Context, repo, snapshot int64) error {
	res, e := s.q().ExecContext(ctx, `update code_snapshots set source_root=? where id=? and repo_id=? and source_root=? and worktree_dirty=1`, OrgCodeRetiredRoot, snapshot, repo, OrgCodeStageRoot)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if e != nil || n != 1 {
		return errors.New("unexpected obsolete stage owner")
	}
	return nil
}

// PromoteOrgCodePage performs a small atomic switch after the caller's fresh
// authenticated default-head confirmation. Old data stays invisible during
// bounded cleanup; no bulk FTS insert/delete is part of the switch.
func (s *Store) PromoteOrgCodePage(ctx context.Context, p OrgCodePublication) (OrgCodeReceipt, error) {
	r, e := p.receipt()
	if e != nil {
		return r, e
	}
	if IsIncumbentOrgCodeRepo(r.GitHubRepoID) {
		return r, errors.New("incumbent snapshot cannot be promoted here")
	}
	generation, expiry, e := s.checkOrgCodeAuthority(ctx, r, time.Now())
	if e != nil {
		return r, e
	}
	bound, cancel := context.WithDeadline(ctx, expiry)
	defer cancel()
	now := time.Now().UTC()
	e = s.withOrgCodePageTx(bound, r.RepoID, func(tx *Store, cookie int64) error {
		if err := tx.requireOrgCodePaging(bound); err != nil {
			return err
		}
		if e := tx.checkPageGeneration(bound, r, generation); e != nil {
			return e
		}
		prior, found, e := tx.priorPageReceipt(bound, r)
		if e != nil {
			return e
		}
		if found && prior.Commit == r.Commit && prior.Branch == r.Branch {
			reusable, err := tx.reusableFileReceipt(bound, prior)
			if err != nil {
				return err
			}
			if reusable {
				r = prior
				return tx.checkPageGeneration(bound, r, generation)
			}
		}
		k := orgCodePageKey + r.GitHubRepoID
		cursor, raw, e := tx.pageState(bound, k)
		if e != nil {
			return e
		}
		if raw == "" || cursor.RepoID != r.RepoID || cursor.Cookie != cookie || cursor.Head != p.Manifest.Head || cursor.Manifest != r.ManifestSHA256 || cursor.Digest != r.ManifestSHA256 || cursor.Files != r.FilesIndexed || cursor.Bytes != r.BytesIndexed {
			return errors.New("incomplete prepared file checkpoint")
		}
		if proof := p.Ancestry; proof != nil {
			if proof.Snapshot != cursor.Snapshot || proof.Repository != r.GitHubRepoID || proof.NativeRepo != r.RepoID || proof.Branch != r.Branch || proof.Base != r.Commit || proof.BaseTree != r.Tree || proof.Head == r.Commit || !orgCodeHex(proof.Head, len(r.Commit)) || !orgCodeHex(proof.HeadTree, len(r.Tree)) || proof.Observed.Before(p.SourceTime) || proof.Observed.After(now) || now.Sub(proof.Observed) > time.Minute || found && (prior.Commit != proof.Previous || prior.SnapshotID != proof.PriorSnapshot || prior.Branch != r.Branch) || !found && (proof.Previous != "" || proof.PriorSnapshot != 0) {
				return errors.New("invalid current native file ancestry evidence")
			}
			at, e := tx.originalStageObservation(bound, cursor)
			if e != nil || at.IsZero() || !at.Equal(p.SourceTime) {
				return errors.New("source stage observation changed before ancestry publication")
			}
			var observed struct {
				Repository struct {
					ID   string `json:"github_repo_id"`
					Node string `json:"node_id"`
					Name string `json:"full_name"`
				}
				Head struct {
					Branch, Commit, Tree string
					Empty                bool
				}
				Observed time.Time
			}
			source, e := tx.AnalyticsState(bound, "org_code_progress_v1:"+r.GitHubRepoID)
			if e != nil || orgCodeDecode(source, &observed) != nil || observed.Repository.ID != r.GitHubRepoID || observed.Repository.Node != r.NodeID || observed.Repository.Name != r.FullName || observed.Head.Empty || observed.Head.Branch != r.Branch || observed.Head.Commit != proof.Head || observed.Head.Tree != proof.HeadTree || !observed.Observed.Equal(proof.Observed) {
				return errors.New("default branch changed before historical file publication")
			}
			data, _ := json.Marshal(proof)
			if e = tx.SetAnalyticsState(bound, fmt.Sprintf("org_code_ancestry_v1:%s:%s:%d:%s", r.GitHubRepoID, r.Commit, cursor.Snapshot, proof.Observed.UTC().Format(time.RFC3339Nano)), string(data)); e != nil {
				return e
			}
		}
		if e := tx.supersedeOrgCodeUnborn(bound, r); e != nil {
			return e
		}
		if _, e = tx.q().ExecContext(bound, `update code_snapshots set source_root=?,worktree_dirty=1,indexed_at='' where repo_id=? and id<>? and source_root not in (?,?)`, OrgCodeRetiredRoot, r.RepoID, cursor.Snapshot, OrgCodeStageRoot, OrgCodeRetiredRoot); e != nil {
			return e
		}
		r.Publication = orgCodePagedPublication
		r.AcceptedAt = now.Format(time.RFC3339Nano)
		r.SnapshotID = cursor.Snapshot
		r.GrantGeneration = generation
		if p.Ancestry != nil {
			data, _ := json.Marshal(r)
			if e = tx.SetAnalyticsState(bound, "org_file_ancestry_prune_v1:"+r.GitHubRepoID, string(data)); e != nil {
				return e
			}
		}
		res, e := tx.q().ExecContext(bound, `update code_snapshots set source_root=?,worktree_dirty=0,indexed_at=? where id=? and repo_id=? and source_root=? and git_sha=? and file_count=? and byte_count=?`, r.sourceRoot(), r.AcceptedAt, r.SnapshotID, r.RepoID, OrgCodeStageRoot, r.Commit, r.FilesIndexed, r.BytesIndexed)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil || n != 1 {
			return errors.New("staged snapshot unavailable at promotion")
		}
		b, e := json.Marshal(r)
		if e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(bound, OrgCodeManifestPrefix+r.GitHubRepoID, string(b)); e != nil {
			return e
		}
		seal, err := json.Marshal(orgCodePageSeal{Receipt: r, Cookie: cookie})
		if err != nil {
			return err
		}
		if err = tx.SetAnalyticsState(bound, fmt.Sprintf("%s%d", orgCodeSealPrefix, r.SnapshotID), string(seal)); err != nil {
			return err
		}
		if _, e = tx.q().ExecContext(bound, "delete from analytics_collection_state where name=?", k); e != nil {
			return e
		}
		return tx.checkPageGeneration(bound, r, generation)
	})
	return r, e
}

func (s *Store) PruneRetiredCodePage(ctx context.Context, repo int64) (bool, error) {
	done := false
	e := s.withOrgCodePageTx(ctx, repo, func(tx *Store, _ int64) error {
		if err := tx.requireOrgCodePaging(ctx); err != nil {
			return err
		}
		var id int64
		err := tx.q().QueryRowContext(ctx, "select coalesce(min(id),0) from code_snapshots where repo_id=? and source_root=?", repo, OrgCodeRetiredRoot).Scan(&id)
		if err != nil {
			return err
		}
		if id == 0 {
			done = true
			return nil
		}
		var providerID string
		if err := tx.q().QueryRowContext(ctx, "select github_repo_id from repositories where id=?", repo).Scan(&providerID); err != nil {
			return err
		}
		for _, key := range []string{OrgCodeManifestPrefix + providerID, orgCodePageKey + providerID} {
			raw, err := tx.AnalyticsState(ctx, key)
			if err != nil {
				return err
			}
			if raw == "" {
				continue
			}
			var pointer struct {
				SnapshotID int64 `json:"snapshot_id"`
				Snapshot   int64
			}
			if err := json.Unmarshal([]byte(raw), &pointer); err != nil {
				return errors.New("invalid code pointer before retirement")
			}
			if (key == OrgCodeManifestPrefix+providerID && pointer.SnapshotID <= 0) || (key == orgCodePageKey+providerID && pointer.Snapshot <= 0) || pointer.SnapshotID == id || pointer.Snapshot == id {
				return errors.New("retired code snapshot remains referenced")
			}
		}
		rows, e := tx.q().QueryContext(ctx, "select id,byte_size,repo_id from code_documents where snapshot_id=? order by path limit ?", id, orgCodePageRows)
		if e != nil {
			return e
		}
		var ids []int64
		var total int64
		for rows.Next() {
			var i, sz, owner int64
			if e = rows.Scan(&i, &sz, &owner); e != nil {
				rows.Close()
				return e
			}
			if owner != repo || sz < 0 || sz > codeindex.DefaultMaxFileBytes {
				rows.Close()
				return errors.New("retired code ownership differs")
			}
			if len(ids) > 0 && total+sz > orgCodePageBytes {
				break
			}
			ids = append(ids, i)
			total += sz
		}
		if e = rows.Err(); e != nil {
			rows.Close()
			return e
		}
		rows.Close()
		if len(ids) == 0 {
			if _, e := tx.q().ExecContext(ctx, "delete from analytics_collection_state where name=?", fmt.Sprintf("%s%d", orgCodeSealPrefix, id)); e != nil {
				return e
			}
			_, e = tx.q().ExecContext(ctx, "delete from code_snapshots where id=? and repo_id=? and source_root=?", id, repo, OrgCodeRetiredRoot)
			return e
		}
		stmt, e := tx.q().PrepareContext(ctx, "delete from code_documents where id=? and repo_id=? and snapshot_id=?")
		if e != nil {
			return e
		}
		defer stmt.Close()
		for _, i := range ids {
			res, e := stmt.ExecContext(ctx, i, repo, id)
			if e != nil {
				return e
			}
			n, e := res.RowsAffected()
			if e != nil || n != 1 {
				return fmt.Errorf("retired file %d moved", i)
			}
		}
		return nil
	})
	return done, e
}

// CompletedOrgFileStage returns the existing source's sealed hidden position.
// A previous executable's nonempty stage retains its first stored observation
// on the actual member rows. An empty legacy stage waits for current-tip proof.
func (s *Store) CompletedOrgFileStage(ctx context.Context, id string) (orgcode.Head, time.Time, int64, bool, error) {
	q, raw, e := s.pageState(ctx, orgCodePageKey+id)
	if e != nil || raw == "" || q.Digest != q.Manifest {
		return orgcode.Head{}, time.Time{}, 0, false, e
	}
	cookie, e := s.orgCodeGuardCookie(ctx)
	if e != nil || q.Cookie != cookie {
		return orgcode.Head{}, time.Time{}, 0, false, errors.New("file stage schema changed")
	}
	at, e := s.originalStageObservation(ctx, q)
	return q.Head, at, q.Snapshot, e == nil, e
}
func (s *Store) originalStageObservation(ctx context.Context, q orgPageState) (time.Time, error) {
	if !q.FirstObserved.IsZero() || q.Files == 0 {
		return q.FirstObserved, nil
	}
	var raw string
	e := s.q().QueryRowContext(ctx, "select updated_at from code_documents where snapshot_id=? and repo_id=? order by path limit 1", q.Snapshot, q.RepoID).Scan(&raw)
	if e != nil {
		return time.Time{}, e
	}
	return time.Parse(time.RFC3339Nano, raw)
}
