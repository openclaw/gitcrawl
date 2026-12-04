package orgcode

import (
	"context"
	"database/sql"
	"errors"
)

// AbandonPending releases an unfinished/limited generation only when its
// sole owner explicitly confirms it is no longer scheduled for resumption.
// It cannot abandon a complete (potentially accepted) manifest. No objects
// are removed until a PruneAccepted turn; reopening this head before that
// revives it via the same bounded reset path as an interrupted retirement.
func (e *Engine) AbandonPending(ctx context.Context) error {
	r, err := e.db.ExecContext(ctx, "UPDATE gen SET state='retiring' WHERE id=? AND state IN ('pending','reset','limit','retiring')", e.gen)
	if err != nil {
		return classify(err)
	}
	n, err := r.RowsAffected()
	if err == nil && n == 0 {
		return errors.New("cannot abandon a completed or absent generation")
	}
	return err
}

// PruneAccepted operates ONLY on the grant-private, rebuildable staging DB.
// The single owner must have durably published this head in the native store,
// and serialize acceptance/publication with maintenance. Completing Step is
// not acceptance. Older completed/limit generations are superseded; all
// pending/reset heads and generations opened after this one are retained
// unless explicitly abandoned.
// Repeat until done. One unit removes at most one member, frame, generation,
// blob, or directory entry. SQLite transactions persist the remaining ordered
// worklist and root/edge references together, including on cancellation.
func (e *Engine) PruneAccepted(ctx context.Context, maxWork int) (bool, error) {
	if maxWork < 1 {
		return false, errors.New("positive prune budget required")
	}
	// Bound lock/journal lifetime even for callers supplying an enormous budget.
	maxWork = min(maxWork, 256)
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return false, classify(err)
	}
	defer tx.Rollback()
	var row int64
	var state string
	if err = tx.QueryRowContext(ctx, "SELECT rowid,state FROM gen WHERE id=?", e.gen).Scan(&row, &state); err != nil {
		return false, err
	}
	if state != "done" {
		return false, ErrIncomplete
	}
	done := false
	for range maxWork {
		done, err = pruneUnit(ctx, tx, row)
		if err != nil {
			return false, classify(err)
		}
		if done {
			break
		}
	}
	if err = tx.Commit(); err != nil {
		return false, classify(err)
	}
	return done, nil
}

// Consume from the beginning of an indexed prefix. Deleted rows themselves
// advance the cursor; there is no OFFSET, count, table scan, or huge cascade.
func removeManifestUnit(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	for _, q := range []string{
		"DELETE FROM members WHERE g=?1 AND p=(SELECT p FROM members WHERE g=?1 ORDER BY p LIMIT 1)",
		"DELETE FROM frames WHERE g=?1 AND d=(SELECT d FROM frames WHERE g=?1 ORDER BY d LIMIT 1)",
	} {
		r, err := tx.ExecContext(ctx, q, id)
		if err != nil {
			return false, err
		}
		n, err := r.RowsAffected()
		if err != nil || n != 0 {
			return n != 0, err
		}
	}
	return false, nil
}

func pruneUnit(ctx context.Context, tx *sql.Tx, accepted int64) (bool, error) {
	for _, state := range []string{"retiring", "done", "limit"} {
		var g, root string
		var err error
		if state == "retiring" {
			// Already authorized by this/another accepted sweep or AbandonPending.
			err = tx.QueryRowContext(ctx, "SELECT id,root FROM gen WHERE state='retiring' ORDER BY rowid LIMIT 1").Scan(&g, &root)
		} else {
			err = tx.QueryRowContext(ctx, "SELECT id,root FROM gen WHERE state=? AND rowid<? ORDER BY rowid LIMIT 1", state, accepted).Scan(&g, &root)
		}
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return false, err
		}
		if state != "retiring" {
			if _, err = tx.ExecContext(ctx, "UPDATE gen SET state='retiring' WHERE id=?", g); err != nil {
				return false, err
			}
		}
		removed, err := removeManifestUnit(ctx, tx, g)
		if err != nil || removed {
			return false, err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM gen WHERE id=?", g); err != nil {
			return false, err
		}
		_, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO garbage VALUES('tree',?)", root)
		return false, err
	}
	var kind, oid string
	err := tx.QueryRowContext(ctx, "SELECT kind,oid FROM garbage ORDER BY kind,oid LIMIT 1").Scan(&kind, &oid)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	// Recheck graph references at deletion time; a newer generation may now
	// share a previously queued object. Git IDs are scoped to this DB only.
	var live bool
	if kind == "tree" {
		err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM gen WHERE root=?1) OR EXISTS(SELECT 1 FROM entries WHERE oid=?1 AND mode='40000')", oid).Scan(&live)
	} else {
		err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM entries WHERE oid=? AND mode IN ('100644','100755'))", oid).Scan(&live)
	}
	if err != nil {
		return false, err
	}
	if !live && kind == "tree" {
		// First remove the completeness marker. If this root becomes reachable
		// again mid-sweep, Step re-verifies a full tree and fills missing entries.
		if _, err = tx.ExecContext(ctx, "DELETE FROM trees WHERE oid=?", oid); err != nil {
			return false, err
		}
		var k, mode, child string
		err = tx.QueryRowContext(ctx, "SELECT k,mode,oid FROM entries WHERE tree=? ORDER BY k LIMIT 1", oid).Scan(&k, &mode, &child)
		if err == nil {
			if _, err = tx.ExecContext(ctx, "DELETE FROM entries WHERE tree=? AND k=?", oid, k); err != nil {
				return false, err
			}
			childKind := ""
			switch mode {
			case "40000":
				childKind = "tree"
			case "100644", "100755":
				childKind = "blob"
			}
			if childKind != "" {
				_, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO garbage VALUES(?,?)", childKind, child)
			}
			return false, err
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	} else if !live {
		if _, err = tx.ExecContext(ctx, "DELETE FROM blobs WHERE oid=?", oid); err != nil {
			return false, err
		}
	}
	_, err = tx.ExecContext(ctx, "DELETE FROM garbage WHERE kind=? AND oid=?", kind, oid)
	return false, err
}
