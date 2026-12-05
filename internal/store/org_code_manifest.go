package store

import (
	"context"
	"crypto/sha1" // Git object identity, not an authorization primitive.
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/openclaw/gitcrawl/internal/orgcode"
)

const OrgCodeManifestPrefix = "org_code_manifest_v1:"
const orgCodeReceiptSchema = "gitcrawl.org-code-manifest.v1"
const orgCodeDBBudget = 20 * time.Second

// SourceTime is when the controller confirmed this pinned default-branch head,
// not the committer date. A delayed older observation cannot replace a newer one.
type OrgCodeAncestry struct {
	Snapshot                                         int64
	PriorSnapshot                                    int64
	Repository                                       string
	NativeRepo                                       int64
	Branch, Previous, Base, BaseTree, Head, HeadTree string
	Observed                                         time.Time
}
type OrgCodePublication struct {
	Ancestry        *OrgCodeAncestry
	ObservedHeadTTL time.Duration // local-only background stage must match the current source-owner checkpoint
	OrgLogin, OrgID string
	LocalRepoID     int64
	SourceTime      time.Time
	Manifest        orgcode.Receipt
}

// OrgCodeReceipt describes one accepted immutable generation. Only its current
// pointer is retained; it is never an authorization source. No receipt means no
// accepted manifest (including an unborn repository); an empty committed tree
// or a tree with no eligible files has an explicit complete_empty receipt.
type OrgCodeReceipt struct {
	Publication       string `json:"publication,omitempty"`
	Schema            string `json:"schema"`
	Status            string `json:"status"`
	OrgLogin          string `json:"org_login"`
	OrgID             string `json:"org_id"`
	GitHubRepoID      string `json:"github_repo_id"`
	NodeID            string `json:"node_id"`
	FullName          string `json:"full_name"`
	RepoID            int64  `json:"repo_id"`
	SnapshotID        int64  `json:"snapshot_id"`
	Branch            string `json:"branch"`
	Commit            string `json:"commit"`
	Tree              string `json:"tree"`
	ManifestSHA256    string `json:"manifest_sha256"`
	FilesIndexed      int    `json:"files_indexed"`
	BytesIndexed      int64  `json:"bytes_indexed"`
	SkippedLarge      int    `json:"skipped_large"`
	SkippedBinary     int    `json:"skipped_binary"`
	SkippedNonRegular int    `json:"skipped_non_regular"`
	SourceTime        string `json:"source_time"`
	AcceptedAt        string `json:"accepted_at"`
	GrantGeneration   string `json:"grant_generation"`
}

func orgCodePositiveID(s string) bool {
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == s
}
func orgCodeHex(s string, n int) bool {
	if len(s) != n || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (p OrgCodePublication) receipt() (OrgCodeReceipt, error) {
	r := p.Manifest
	h := r.Head
	org, name, ok := strings.Cut(h.FullName, "/")
	if !r.Complete || !ok || org != p.OrgLogin || org == "" || name == "" || strings.Contains(name, "/") || !orgCodePositiveID(p.OrgID) || !orgCodePositiveID(h.RepoID) || p.LocalRepoID <= 0 || h.NodeID == "" || h.Branch == "" || p.SourceTime.IsZero() || !orgCodeHex(r.Digest, 64) || (len(h.Commit) != 40 && len(h.Commit) != 64) || !orgCodeHex(h.Commit, len(h.Commit)) || !orgCodeHex(h.Tree, len(h.Commit)) || r.FilesIndexed < 0 || r.BytesIndexed < 0 || r.SkippedLarge < 0 || r.SkippedBinary < 0 || r.SkippedNonRegular < 0 {
		return OrgCodeReceipt{}, errors.New("invalid or incomplete organization code manifest")
	}
	status := "complete"
	if r.FilesIndexed == 0 {
		status = "complete_empty"
	}
	return OrgCodeReceipt{Schema: orgCodeReceiptSchema, Status: status, OrgLogin: org, OrgID: p.OrgID, GitHubRepoID: h.RepoID, NodeID: h.NodeID, FullName: h.FullName, RepoID: p.LocalRepoID, Branch: h.Branch, Commit: h.Commit, Tree: h.Tree, ManifestSHA256: r.Digest, FilesIndexed: r.FilesIndexed, BytesIndexed: r.BytesIndexed, SkippedLarge: r.SkippedLarge, SkippedBinary: r.SkippedBinary, SkippedNonRegular: r.SkippedNonRegular, SourceTime: p.SourceTime.UTC().Format(time.RFC3339Nano)}, nil
}

// OrgCodeIterator is satisfied by (*orgcode.Engine).Iterate. It must walk the
// sealed generation in bytewise path order. For unchanged nonempty files an
// omitted Text requests checked reuse of the exact repo/path/hash/size row.
type OrgCodeIterator func(context.Context, func(orgcode.Member) error) error

type orgCodeStage struct {
	f    *os.File
	rows []orgcode.Member
}

func (s *Store) stageOrgCode(ctx context.Context, r OrgCodeReceipt, stream OrgCodeIterator, st *orgCodeStage) error {
	if stream == nil {
		return errors.New("missing code manifest iterator")
	}
	digest := orgcode.DigestSeed()
	var total int64
	var last string
	var failed error
	add := func(m orgcode.Member) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(st.rows) >= r.FilesIndexed || m.ByteSize < 0 || m.ByteSize > r.BytesIndexed-total || !orgCodeHex(m.BlobOID, len(r.Tree)) || !orgCodeHex(m.SHA256, 64) || m.Path <= last || len(m.Path) > 32768 || !utf8.ValidString(m.Path) || path.Clean(m.Path) != m.Path || path.IsAbs(m.Path) || m.Path == "." || m.Path == ".." || strings.HasPrefix(m.Path, "../") || strings.ContainsRune(m.Path, 0) || m.Language == "" || !utf8.ValidString(m.Language) || strings.ContainsRune(m.Language, 0) {
			return errors.New("invalid, duplicate, or unordered manifest member")
		}
		if m.Text == "" && m.ByteSize > 0 {
			if err := s.q().QueryRowContext(ctx, `SELECT d.text_content FROM code_documents d JOIN code_snapshots s ON d.snapshot_id=s.id AND s.repo_id=d.repo_id WHERE d.repo_id=? AND d.path=? AND d.content_hash=? AND d.byte_size=? AND s.worktree_dirty=0 ORDER BY s.id DESC LIMIT 1`, r.RepoID, m.Path, m.SHA256, m.ByteSize).Scan(&m.Text); err != nil {
				return fmt.Errorf("reuse code document: %w", err)
			}
		}
		if err := verifyOrgMemberBytes(m); err != nil {
			return err
		}
		if _, err := io.WriteString(st.f, m.Text); err != nil {
			return err
		}
		m.Text = ""
		st.rows = append(st.rows, m)
		total += m.ByteSize
		last = m.Path
		digest = orgcode.DigestNext(digest, m)
		return nil
	}
	err := stream(ctx, func(m orgcode.Member) error {
		if failed == nil {
			failed = add(m)
		}
		return failed
	})
	if err != nil {
		return err
	}
	if failed != nil {
		return failed
	}
	if len(st.rows) != r.FilesIndexed || total != r.BytesIndexed || digest != r.ManifestSHA256 {
		return errors.New("sealed manifest count/bytes/digest mismatch")
	}
	return ctx.Err()
}

// PublishOrgCodeManifest stages and verifies the complete stream without an
// archive writer lock, then atomically replaces only the authorized repository.
func (s *Store) PublishOrgCodeManifest(ctx context.Context, p OrgCodePublication, stream OrgCodeIterator) (OrgCodeReceipt, error) {
	if IsIncumbentOrgCodeRepo(p.Manifest.Head.RepoID) {
		return OrgCodeReceipt{}, errors.New("repository belongs to the incumbent code publisher")
	}
	return s.publishOrgCodeManifest(ctx, p, stream, time.Now)
}

func (s *Store) publishOrgCodeManifest(ctx context.Context, p OrgCodePublication, stream OrgCodeIterator, now func() time.Time) (OrgCodeReceipt, error) {
	var zero OrgCodeReceipt
	r, err := p.receipt()
	if err != nil {
		return zero, err
	}
	if s.queries != nil {
		return zero, errors.New("organization code publication requires standalone archive handle")
	}
	// Preflight before consuming even local content. Pin generation so a withdrawal
	// followed by regrant while staging cannot authorize this stale attempt.
	pre, cancel := context.WithTimeout(ctx, orgCodeDBBudget)
	generation, expiry, err := s.checkOrgCodeAuthority(pre, r, now())
	cancel()
	if err != nil {
		return zero, err
	}
	r.GrantGeneration = generation
	f, err := os.CreateTemp("", "gitcrawl-org-code-*")
	if err != nil {
		return zero, err
	}
	// Unlink immediately where supported; a crash must not leave a private
	// plaintext copy behind. Windows falls back to close/remove on return.
	if err := os.Remove(f.Name()); err != nil {
		defer os.Remove(f.Name())
	}
	defer f.Close()
	st := orgCodeStage{f: f}
	bound, release := context.WithDeadline(ctx, expiry)
	defer release()
	if err = s.stageOrgCode(bound, r, stream, &st); err != nil {
		return zero, err
	}
	db, stop := context.WithTimeout(bound, orgCodeDBBudget)
	defer stop()
	err = s.withOptionalOrgCodeTx(db, r.RepoID, func(tx *Store) error {
		// Serialize even the idempotent case with grant withdrawals. A deferred
		// read transaction alone could approve a superseded WAL snapshot.
		if _, err := tx.q().ExecContext(db, `UPDATE analytics_collection_state SET value=value WHERE 0`); err != nil {
			return err
		}
		check := func() error {
			gen, _, err := tx.checkOrgCodeAuthority(db, r, now())
			if err != nil {
				return err
			}
			if gen != generation {
				return errors.New("organization grant generation changed")
			}
			if deadline, ok := db.Deadline(); ok && !now().Before(deadline) {
				return context.DeadlineExceeded
			}
			return db.Err()
		}
		if err := check(); err != nil {
			return err
		}
		if err := tx.supersedeOrgCodeUnborn(db, r); err != nil {
			return err
		}
		key := OrgCodeManifestPrefix + r.GitHubRepoID
		raw, err := tx.AnalyticsState(db, key)
		if err != nil {
			return err
		}
		previous := OrgCodeReceipt{}
		if raw != "" {
			if err = orgCodeDecode(raw, &previous); err != nil {
				return err
			}
			if previous.Schema != r.Schema || previous.GitHubRepoID != r.GitHubRepoID || previous.OrgID != r.OrgID || previous.OrgLogin != r.OrgLogin || previous.NodeID != r.NodeID || previous.FullName != r.FullName || previous.RepoID != r.RepoID || previous.SnapshotID <= 0 {
				return errors.New("prior organization code receipt binding differs")
			}
			priorAt, err := time.Parse(time.RFC3339Nano, previous.SourceTime)
			if err != nil {
				return err
			}
			accepted, stampErr := time.Parse(time.RFC3339Nano, previous.AcceptedAt)
			status := "complete"
			if previous.FilesIndexed == 0 {
				status = "complete_empty"
			}
			if stampErr != nil || accepted.Before(priorAt) || previous.Status != status || !orgCodePositiveID(previous.GrantGeneration) || !orgCodeHex(previous.ManifestSHA256, 64) || previous.FilesIndexed < 0 || previous.BytesIndexed < 0 || previous.SkippedLarge < 0 || previous.SkippedBinary < 0 || previous.SkippedNonRegular < 0 {
				return errors.New("invalid prior organization code receipt")
			}
			same := previous.Commit == r.Commit && previous.Branch == r.Branch
			if (previous.Commit == r.Commit && previous.Tree != r.Tree) || (previous.Tree == r.Tree && (previous.ManifestSHA256 != r.ManifestSHA256 || previous.BytesIndexed != r.BytesIndexed || previous.FilesIndexed != r.FilesIndexed || previous.SkippedBinary != r.SkippedBinary || previous.SkippedLarge != r.SkippedLarge || previous.SkippedNonRegular != r.SkippedNonRegular)) {
				return errors.New("equivocated pinned organization code manifest")
			}
			if !same && !p.SourceTime.After(priorAt) {
				return errors.New("stale organization code source observation")
			}
			if same {
				if err = tx.verifyOrgCodeSnapshot(db, previous, &st); err != nil {
					return err
				}
				r = previous
				return check()
			}
		}
		r.AcceptedAt = now().UTC().Format(time.RFC3339Nano)
		if err = tx.replaceOrgCode(db, &r, &st); err != nil {
			return err
		}
		v, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if err = tx.SetAnalyticsState(db, key, string(v)); err != nil {
			return err
		}
		return check()
	})
	if err != nil {
		return zero, err
	}
	return r, nil
}

func verifyOrgMemberBytes(m orgcode.Member) error {
	var h hash.Hash = sha256.New()
	if len(m.BlobOID) == 40 {
		h = sha1.New()
	}
	fmt.Fprintf(h, "blob %d\x00", m.ByteSize)
	io.WriteString(h, m.Text)
	if int64(len(m.Text)) != m.ByteSize || !utf8.ValidString(m.Text) || strings.ContainsRune(m.Text, 0) || fmt.Sprintf("%x", sha256.Sum256([]byte(m.Text))) != m.SHA256 || hex.EncodeToString(h.Sum(nil)) != m.BlobOID {
		return errors.New("manifest member content/size/object mismatch")
	}
	return nil
}
