package orgcode

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"

	"github.com/openclaw/gitcrawl/internal/codeindex"
)

// Accessors for the grant-private preparation store. File eligibility is the
// ordinary code-index policy. Total capacity bounds a durable on-disk transfer;
// a limit is reported as incomplete and never becomes an accepted manifest.
func PreparedLimits() Limits {
	return Limits{MaxFileBytes: codeindex.DefaultMaxFileBytes, MaxFiles: 1_000_000, MaxTotalBytes: 4 << 30, MaxCacheBytes: 12 << 30}
}

// OpenCompletePrepared serves only an exact, complete immutable generation.
// It does not provision files or run the staging writer's migrations.
func OpenCompletePrepared(ctx context.Context, root, grant string, h Head) (*Engine, error) {
	if !validLabel(grant) || !validLabel(h.NodeID) || !validOID(h.Commit) || !validOID(h.Tree) {
		return nil, errors.New("invalid prepared source binding")
	}
	id, e := strconv.ParseUint(h.RepoID, 10, 64)
	if e != nil || id == 0 || strconv.FormatUint(id, 10) != h.RepoID {
		return nil, errors.New("invalid prepared repository ID")
	}
	dir := filepath.Join(root, "grant-v2-"+hashJSON(grant))
	file := filepath.Join(dir, h.RepoID+".sqlite")
	for _, p := range []string{root, dir, file} {
		st, err := os.Lstat(p)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if (p == file && st.Size() > PreparedLimits().MaxCacheBytes) || st.Mode().Perm()&0077 != 0 || (p == file && !st.Mode().IsRegular()) || (p != file && !st.IsDir()) {
			return nil, errors.New("unsafe prepared source")
		}
	}
	u := url.URL{Scheme: "file", Path: file}
	params := u.Query()
	params.Set("mode", "ro")
	params.Add("_pragma", "query_only(1)")
	params.Add("_pragma", "busy_timeout(250)")
	u.RawQuery = params.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	limits := PreparedLimits()
	engine := &Engine{db: db, head: h, limits: limits, gen: hashJSON([]any{"orgcode-v1", h, limits.MaxFileBytes, limits.MaxTotalBytes, limits.MaxFiles})}
	var matches bool
	err = db.QueryRowContext(ctx, "select exists(select 1 from identity where singleton=1 and id=? and node=?) and exists(select 1 from gen where id=? and state='done' and root=?)", h.RepoID, h.NodeID, engine.gen, h.Tree).Scan(&matches)
	if err != nil || !matches {
		db.Close()
		return nil, err
	}
	return engine, nil
}
