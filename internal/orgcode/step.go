package orgcode

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var errYield = errors.New("turn budget spent")
var errCheckpoint = errors.New("checkpoint before provider call")

type turn struct {
	b            Budget
	requests     int
	bytes        int64
	batch        int
	localObjects bool
}

func (t *turn) allow(n int64) error {
	if t.requests >= t.b.MaxRequests || n > t.b.MaxBlobBytes-t.bytes {
		return errYield
	}
	if t.batch > 0 && !t.localObjects {
		return errCheckpoint
	}
	t.requests++
	t.bytes += n
	return nil
}

// Step advances at most one turn without resolving a branch or live eligibility.
// An ordinary budget yield returns an incomplete receipt and nil. Source and
// context errors leave this generation resumable; ErrLimit is not an empty scan.
func (e *Engine) Step(ctx context.Context, s Source, b Budget) (Receipt, error) {
	return e.step(ctx, s, b, false)
}

// StepLocalObjects batches verified, already acquired objects. This is never a
// provider transport: the source must not perform network I/O.
func (e *Engine) StepLocalObjects(ctx context.Context, s LocalObjects, b Budget) (Receipt, error) {
	return e.step(ctx, s, b, true)
}

type LocalObjects interface {
	Source
	LocalGitObjects()
}

func (e *Engine) step(ctx context.Context, s Source, b Budget, local bool) (r Receipt, err error) {
	r, err = e.Status(ctx)
	if err != nil || r.Complete {
		return r, err
	}
	if s == nil {
		return r, errors.New("missing Git object source")
	}
	if b.MaxRequests == 0 {
		b.MaxRequests = 8
	}
	if b.MaxWork == 0 {
		b.MaxWork = 256
	}
	if b.MaxBlobBytes == 0 {
		b.MaxBlobBytes = max(4<<20, e.limits.MaxFileBytes)
	}
	if b.MaxDuration == 0 {
		b.MaxDuration = 15 * time.Second
	}
	units := 64
	if local {
		units = 256
	}
	if b.MaxRequests < 1 || b.MaxWork < 1 || b.MaxBlobBytes < e.limits.MaxFileBytes || b.MaxDuration <= 0 {
		return r, errors.New("invalid turn budget (must admit one policy-sized blob)")
	}
	turnCtx, cancel := context.WithTimeout(ctx, b.MaxDuration)
	defer cancel()
	// Exhausting this engine's own time slice is a normal budget yield, even
	// mid-fetch. Report only the committed checkpoint. Do not swallow an
	// outer cancellation, a joined provider/authority error or a storage fault.
	defer func() {
		if err == context.DeadlineExceeded && turnCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
			r, err = e.Status(ctx)
		}
	}()
	t := turn{b: b, localObjects: local}
	work := 0
	for work < b.MaxWork && turnCtx.Err() == nil {
		tx, err := e.db.BeginTx(turnCtx, nil)
		if err != nil {
			return r, classify(err)
		}
		t.batch = 0
		txStart := time.Now()
		stop := false
		for work < b.MaxWork && t.batch < units {
			done, uerr := e.unit(turnCtx, tx, s, &t)
			if errors.Is(uerr, errCheckpoint) {
				break
			}
			if errors.Is(uerr, errYield) {
				stop = true
				break
			}
			if errors.Is(uerr, ErrLimit) {
				_, err = tx.ExecContext(turnCtx, "UPDATE gen SET state='limit' WHERE id=?", e.gen)
				if err == nil {
					err = tx.Commit()
				} else {
					tx.Rollback()
				}
				if err != nil {
					return r, classify(err)
				}
				r, _ = e.Status(ctx)
				return r, uerr
			}
			if uerr != nil {
				tx.Rollback()
				return r, classify(uerr)
			}
			work++
			t.batch++
			// Commit useful local progress before a slow filesystem consumes the
			// entire short eligibility window, even on a cold generation.
			if local && !done && time.Since(txStart) >= 40*time.Millisecond {
				break
			}
			if done {
				stop = true
				break
			}
		}
		if err = tx.Commit(); err != nil {
			return r, classify(err)
		}
		if stop {
			break
		}
	}
	return e.Status(ctx)
}
func (e *Engine) unit(ctx context.Context, tx *sql.Tx, s Source, t *turn) (bool, error) {
	var state, digest string
	var files int
	var indexed int64
	err := tx.QueryRowContext(ctx, "SELECT state,n,b,digest FROM gen WHERE id=?", e.gen).Scan(&state, &files, &indexed, &digest)
	if err != nil {
		return false, err
	}
	if state == "done" {
		return true, nil
	}
	if state == "reset" {
		removed, err := removeManifestUnit(ctx, tx, e.gen)
		if err != nil || removed {
			return false, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO frames VALUES(?,0,'',?,'')", e.gen, e.head.Tree); err != nil {
			return false, err
		}
		_, err = tx.ExecContext(ctx, "UPDATE gen SET state='pending',n=0,b=0,large=0,bin=0,special=0,digest=? WHERE id=?", DigestSeed(), e.gen)
		return false, err
	}
	if state == "retiring" {
		return false, ErrIncomplete
	}
	if state == "limit" {
		return false, ErrLimit
	}
	var depth int
	var prefix, tree, pos string
	err = tx.QueryRowContext(ctx, "SELECT d,p,oid,pos FROM frames WHERE g=? ORDER BY d DESC LIMIT 1", e.gen).Scan(&depth, &prefix, &tree, &pos)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, "UPDATE gen SET state='done' WHERE id=?", e.gen)
		return true, err
	}
	if err != nil {
		return false, err
	}
	var exists int
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM trees WHERE oid=?)", tree).Scan(&exists); err != nil {
		return false, err
	}
	if exists == 0 {
		if err = t.allow(0); err != nil {
			return false, err
		}
		entries, err := s.FetchTree(ctx, tree)
		if err != nil {
			return false, err
		}
		return false, cacheTree(ctx, tx, tree, entries)
	}
	var key, name, mode, oid string
	var size int64
	err = tx.QueryRowContext(ctx, "SELECT k,name,mode,oid,size FROM entries WHERE tree=? AND k>? ORDER BY k LIMIT 1", tree, pos).Scan(&key, &name, &mode, &oid, &size)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, "DELETE FROM frames WHERE g=? AND d=?", e.gen, depth)
		return false, err
	}
	if err != nil {
		return false, err
	}
	p := prefix + name
	if len(p) > 32768 || depth > 512 {
		return false, fmt.Errorf("%w: path length or depth", ErrLimit)
	}
	switch {
	case mode == "40000":
		_, err = tx.ExecContext(ctx, "INSERT INTO frames VALUES(?,?,?,?, '')", e.gen, depth+1, p+"/", oid)
	case mode != "100644" && mode != "100755":
		_, err = tx.ExecContext(ctx, "UPDATE gen SET special=special+1 WHERE id=?", e.gen)
	case size > e.limits.MaxFileBytes:
		_, err = tx.ExecContext(ctx, "UPDATE gen SET large=large+1 WHERE id=?", e.gen)
	default:
		var sum string
		var cachedSize int64
		err = tx.QueryRowContext(ctx, "SELECT size,sum FROM blobs WHERE oid=?", oid).Scan(&cachedSize, &sum)
		if errors.Is(err, sql.ErrNoRows) {
			if err = t.allow(size); err != nil {
				return false, err
			}
			data, err := s.FetchBlob(ctx, oid, size)
			if err != nil {
				return false, err
			}
			sum, err = cacheBlob(ctx, tx, oid, size, data)
			if err != nil {
				return false, err
			}
		} else if err != nil {
			return false, err
		} else if cachedSize != size {
			return false, errors.New("cached blob size mismatch")
		}
		if sum == "" {
			_, err = tx.ExecContext(ctx, "UPDATE gen SET bin=bin+1 WHERE id=?", e.gen)
		} else {
			if files >= e.limits.MaxFiles || size > e.limits.MaxTotalBytes-indexed {
				return false, fmt.Errorf("%w: text corpus bytes or file count", ErrLimit)
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO members VALUES(?,?,?)", e.gen, p, oid); err == nil {
				digest = DigestNext(digest, Member{Path: p, BlobOID: oid, SHA256: sum, ByteSize: size, Language: language(p)})
				_, err = tx.ExecContext(ctx, "UPDATE gen SET n=n+1,b=b+?,digest=? WHERE id=?", size, digest, e.gen)
			}
		}
	}
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, "UPDATE frames SET pos=? WHERE g=? AND d=?", key, e.gen, depth)
	return false, err
}
