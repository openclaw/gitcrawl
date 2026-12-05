package orgcode

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/openclaw/gitcrawl/internal/codeindex"
	"modernc.org/sqlite"
)

const schema = `CREATE TABLE IF NOT EXISTS identity(singleton INTEGER PRIMARY KEY CHECK(singleton=1),id TEXT NOT NULL,node TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS gen(id TEXT PRIMARY KEY,state TEXT NOT NULL,root TEXT NOT NULL,n INTEGER NOT NULL DEFAULT 0,b INTEGER NOT NULL DEFAULT 0,large INTEGER NOT NULL DEFAULT 0,bin INTEGER NOT NULL DEFAULT 0,special INTEGER NOT NULL DEFAULT 0,digest TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS gen_root ON gen(root);
CREATE INDEX IF NOT EXISTS gen_state ON gen(state);
CREATE TABLE IF NOT EXISTS frames(g TEXT NOT NULL,d INTEGER NOT NULL,p TEXT NOT NULL,oid TEXT NOT NULL,pos TEXT NOT NULL,PRIMARY KEY(g,d)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS trees(oid TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS entries(tree TEXT NOT NULL,k TEXT NOT NULL,name TEXT NOT NULL,mode TEXT NOT NULL,oid TEXT NOT NULL,size INTEGER NOT NULL,PRIMARY KEY(tree,k)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS entries_child ON entries(oid,mode);
CREATE TABLE IF NOT EXISTS garbage(kind TEXT NOT NULL,oid TEXT NOT NULL,PRIMARY KEY(kind,oid)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS blobs(oid TEXT PRIMARY KEY,size INTEGER NOT NULL,sum TEXT NOT NULL,body BLOB) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS members(g TEXT NOT NULL,p TEXT NOT NULL,oid TEXT NOT NULL,PRIMARY KEY(g,p)) WITHOUT ROWID;`

func validOID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil && s == strings.ToLower(s)
}
func validLabel(s string) bool {
	return len(s) > 0 && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func hashJSON(a any) string {
	v, err := json.Marshal(a)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(v))
}
func classify(err error) error {
	var se *sqlite.Error
	if errors.As(err, &se) && se.Code()&255 == 13 {
		return fmt.Errorf("%w: %v", ErrPressure, err)
	}
	return err
}

// OpenForGrant isolates otherwise identical repository IDs and Git objects by
// source grant. grant is the caller's stable, non-secret authorization scope
// identifier (not a token). A changed grant must use a different identifier.
func OpenForGrant(root, grant string, h Head, l Limits) (*Engine, error) {
	return OpenForGrantContext(context.Background(), root, grant, h, l)
}
func OpenForGrantContext(ctx context.Context, root, grant string, h Head, l Limits) (*Engine, error) {
	if !validLabel(grant) {
		return nil, errors.New("invalid source grant")
	}
	if root == "" {
		return nil, errors.New("private staging root required")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	st, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("staging root must be private directory")
	}
	return openContext(ctx, filepath.Join(root, "grant-v2-"+hashJSON(grant)), h, l)
}

// Open creates staging in an ALREADY grant-private root. Use OpenForGrant
// when supplying a common staging directory. MaxCacheBytes bounds the main
// file; rollback journals may need comparable temporary free space. Pruning
// reuses freelist pages, not VACUUM. Unversioned pre-release caches lacking
// root provenance cannot be migrated in place; use a fresh grant namespace.
func Open(root string, h Head, l Limits) (*Engine, error) {
	return openContext(context.Background(), root, h, l)
}
func openContext(ctx context.Context, root string, h Head, l Limits) (*Engine, error) {
	n, err := strconv.ParseUint(h.RepoID, 10, 64)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != h.RepoID || !validLabel(h.NodeID) || !validLabel(h.FullName) || !validLabel(h.Branch) || !validOID(h.Commit) || !validOID(h.Tree) || len(h.Commit) != len(h.Tree) {
		return nil, errors.New("invalid pinned repository identity")
	}
	if l.MaxFileBytes == 0 {
		l.MaxFileBytes = codeindex.DefaultMaxFileBytes
	}
	if l.MaxTotalBytes == 0 {
		l.MaxTotalBytes = codeindex.DefaultMaxTotalBytes
	}
	if l.MaxFiles == 0 {
		l.MaxFiles = codeindex.DefaultMaxFiles
	}
	if l.MaxCacheBytes == 0 {
		l.MaxCacheBytes = 2 << 30
	}
	if l.MaxFileBytes < 1 || l.MaxFiles < 1 || l.MaxTotalBytes < 1 || l.MaxCacheBytes < 65536 {
		return nil, errors.New("invalid staging limits")
	}
	if root == "" {
		return nil, errors.New("private staging root required")
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	st, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("staging root must be private directory")
	}
	p := filepath.Join(root, h.RepoID+".sqlite")
	if st, err = os.Lstat(p); err == nil {
		if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			return nil, errors.New("unsafe staging file")
		}
		if st.Size() > l.MaxCacheBytes {
			return nil, ErrPressure
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	} else {
		f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err = f.Close(); err != nil {
			return nil, err
		}
	}
	u := url.URL{Scheme: "file", Path: p}
	q := u.Query()
	for _, s := range []string{"page_size(4096)", fmt.Sprintf("max_page_count(%d)", l.MaxCacheBytes/4096), "synchronous(FULL)", "busy_timeout(1000)"} {
		q.Add("_pragma", s)
	}
	q.Set("_txlock", "immediate")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	e := &Engine{db: db, head: h, limits: l, gen: hashJSON([]any{"orgcode-v1", h, l.MaxFileBytes, l.MaxTotalBytes, l.MaxFiles})}
	err = e.init(ctx)
	if err != nil {
		db.Close()
		return nil, classify(err)
	}
	return e, nil
}
func (e *Engine) init(ctx context.Context) error {
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(schema); err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT OR IGNORE INTO identity VALUES(1,?,?)", e.head.RepoID, e.head.NodeID); err != nil {
		return err
	}
	var id, node string
	if err = tx.QueryRow("SELECT id,node FROM identity WHERE singleton=1").Scan(&id, &node); err != nil {
		return err
	}
	if id != e.head.RepoID || node != e.head.NodeID {
		return errors.New("repository node identity changed")
	}
	r, err := tx.Exec("INSERT OR IGNORE INTO gen(id,state,root,digest) VALUES(?,'pending',?,?)", e.gen, e.head.Tree, DigestSeed())
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		if _, err = tx.Exec("INSERT INTO frames VALUES(?,0,'',?,'')", e.gen, e.head.Tree); err != nil {
			return err
		}
	}
	if n == 0 {
		// A formerly retired head returned mid-sweep. Rebuild it in bounded
		// Step units before exposing any manifest; its root is still pinned.
		if _, err = tx.Exec("UPDATE gen SET state='reset' WHERE id=? AND state='retiring'", e.gen); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (e *Engine) Status(ctx context.Context) (Receipt, error) {
	r := Receipt{Head: e.head}
	var state string
	err := e.db.QueryRowContext(ctx, "SELECT state,n,b,large,bin,special,digest FROM gen WHERE id=?", e.gen).Scan(&state, &r.FilesIndexed, &r.BytesIndexed, &r.SkippedLarge, &r.SkippedBinary, &r.SkippedNonRegular, &r.Digest)
	r.Complete = state == "done"
	if !r.Complete {
		r.Digest = ""
	}
	if state == "limit" {
		return r, ErrLimit
	}
	return r, err
}

// Iterate only serves committed complete generations. The callback must not call
// this same Engine (its streaming cursor owns the connection).
func (e *Engine) Iterate(ctx context.Context, fn func(Member) error) error {
	return e.iterate(ctx, "", -1, fn)
}

// IterateAfter streams at most limit members strictly after the last committed
// path. Cursor values are bound SQL parameters, never filesystem paths.
func (e *Engine) IterateAfter(ctx context.Context, after string, limit int, fn func(Member) error) error {
	if limit < 1 {
		return errors.New("positive page size required")
	}
	return e.iterate(ctx, after, limit, fn)
}
func (e *Engine) iterate(ctx context.Context, after string, limit int, fn func(Member) error) error {
	// Pin state and membership in one snapshot. A separate status read could
	// race retirement and expose a suffix of a formerly complete manifest.
	tx, err := e.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	if err = tx.QueryRowContext(ctx, "SELECT state FROM gen WHERE id=?", e.gen).Scan(&state); err != nil {
		return err
	}
	if state == "limit" {
		return ErrLimit
	}
	if state != "done" {
		return ErrIncomplete
	}
	rows, err := tx.QueryContext(ctx, "SELECT m.p,m.oid,b.sum,b.size,b.body FROM members m JOIN blobs b ON b.oid=m.oid WHERE m.g=? AND m.p>? ORDER BY m.p LIMIT ?", e.gen, after, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var m Member
		if err = rows.Scan(&m.Path, &m.BlobOID, &m.SHA256, &m.ByteSize, &m.Text); err != nil {
			return err
		}
		m.Language = language(m.Path)
		if err = fn(m); err != nil {
			return err
		}
	}
	return rows.Err()
}
