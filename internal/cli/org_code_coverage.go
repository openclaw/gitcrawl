package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Limits bound owner diagnostics independently of provider or archive sizes.
// Overflow/inconsistency aborts the report, never silently changes its denominator.
const (
	coverageRepoLimit     = 1024
	coverageCatalogLimit  = 4096
	coverageGrantBytes    = 1 << 20
	coverageRecordBytes   = 16 << 10
	coverageMetaBytes     = 256 << 10
	coverageDocumentLimit = 500000
)

var errCoverage = errors.New("organization code coverage: invalid, ambiguous or inconsistent evidence")

type coverageRepo struct {
	orgBinding
	LocalID    int64                 `json:"local_repo_id,omitempty"`
	Status     string                `json:"status"`
	ProgressAt string                `json:"progress_observed_at,omitempty"`
	Progress   string                `json:"progress_status,omitempty"`
	Observed   string                `json:"last_head_observed_at,omitempty"`
	Head       *gh.OrgCodeHead       `json:"last_observed_head,omitempty"`
	SnapshotAt string                `json:"snapshot_indexed_at,omitempty"`
	NextCheck  string                `json:"next_check,omitempty"`
	Accepted   *store.OrgCodeReceipt `json:"accepted_manifest,omitempty"`
	Unborn     *store.OrgCodeUnborn  `json:"accepted_unborn,omitempty"`
}
type coverageReport struct {
	Schema          string         `json:"schema"`
	OrgLogin        string         `json:"org_login"`
	OrgID           string         `json:"org_id"`
	GrantGeneration string         `json:"grant_generation"`
	GrantObserved   string         `json:"grant_observed_at"`
	GrantExpires    string         `json:"grant_expires_at"`
	ReadAt          string         `json:"read_at"`
	Granted         int            `json:"current_public_grants"`
	LocallyVerified int            `json:"locally_verified"`
	Accepted        int            `json:"accepted_manifests"`
	Complete        int            `json:"complete_at_last_observed_head"`
	Files           int64          `json:"files_at_last_complete_heads"`
	Bytes           int64          `json:"bytes_at_last_complete_heads"`
	Counts          map[string]int `json:"status_counts"`
	Repositories    []coverageRepo `json:"repositories"`
}

func (a *App) orgCodeCoverage(ctx context.Context, cfg config.Config, owner string, orgID int64) error {
	if cfg.Remote.Enabled() || !filepath.IsAbs(cfg.DBPath) || filepath.Clean(cfg.DBPath) != cfg.DBPath || orgID <= 0 {
		return errors.New("organization code status requires an existing local native archive and positive org ID")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	path, err := filepath.EvalSymlinks(cfg.DBPath)
	if err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("native archive must be a regular file")
	}
	if _, portable, err := portableStoreRoot(ctx, path); err != nil {
		return err
	} else if portable {
		return errors.New("organization code status refuses portable archives")
	}
	s, err := store.OpenOrgGrantReader(ctx, path)
	if err != nil {
		return err
	}
	defer s.Close()
	tx, err := s.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	report, expires, err := readOrgCodeCoverage(ctx, tx, owner, strconv.FormatInt(orgID, 10), time.Now().UTC())
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return a.writeOrgCodeCoverage(ctx, report, expires, time.Now)
}
func (a *App) writeOrgCodeCoverage(ctx context.Context, report coverageReport, expires time.Time, clock func() time.Time) error {
	now := clock().UTC()
	report.ReadAt = now.Format(time.RFC3339Nano)
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if !clock().Before(expires) {
		return errors.New("organization grant expired during coverage read")
	}
	_, err = a.Stdout.Write(append(data, '\n'))
	return err
}

func readOrgCodeCoverage(ctx context.Context, tx *sql.Tx, owner, orgID string, now time.Time) (r coverageReport, expires time.Time, err error) {
	var g orgPublicSnapshot
	found, e := coverageState(ctx, tx, "org_watch_public_v1:"+owner, coverageGrantBytes, &g)
	if e != nil {
		return r, expires, e
	}
	at, ae := time.Parse(time.RFC3339Nano, g.Observed)
	expires, err = time.Parse(time.RFC3339Nano, g.Expires)
	if !found || err != nil || ae != nil || !g.Complete || g.Schema != "gitcrawl.org-public-grants.v1" || g.OrgLogin != owner || g.OrgID != orgID || coverageID(g.Generation) == 0 || at.IsZero() || at.After(now) || !now.Before(expires) || expires.Sub(at) > orgFreshness || g.Repositories == nil || len(g.Repositories) > coverageRepoLimit {
		return r, expires, errors.New("missing, invalid or expired current organization grant")
	}
	ids, nodes, names := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, v := range g.Repositories {
		org, name, ok := strings.Cut(v.Name, "/")
		lower := strings.ToLower(v.Name)
		if !ok || org != owner || name == "" || strings.Contains(name, "/") || coverageID(v.ID) == 0 || v.Node == "" || v.Visibility != "public" || (v.Membership != "public_org" && v.Membership != "installation") || ids[v.ID] || nodes[v.Node] || names[lower] {
			return r, expires, errCoverage
		}
		ids[v.ID], nodes[v.Node], names[lower] = true, true, true
	}
	r = coverageReport{Schema: "gitcrawl.org-code-coverage.v1", OrgLogin: owner, OrgID: orgID, GrantGeneration: g.Generation, GrantObserved: g.Observed, GrantExpires: g.Expires, Granted: len(g.Repositories), Counts: map[string]int{}, Repositories: []coverageRepo{}}
	sort.Slice(g.Repositories, func(i, j int) bool { return coverageID(g.Repositories[i].ID) < coverageID(g.Repositories[j].ID) })
	// One bounded identity projection; no withdrawn checkpoints, snapshots or text.
	local, e := coverageCatalog(ctx, tx, ids, nodes, names)
	if e != nil {
		return r, expires, e
	}
	docsLeft := coverageDocumentLimit
	for _, v := range g.Repositories {
		row := coverageRepo{orgBinding: v.orgBinding, Status: "pending_binding"}
		l, ok := local[v.ID]
		if ok {
			if l.orgBinding != v.orgBinding || l.Owner != owner || l.Owner+"/"+l.Name != v.Name {
				return r, expires, errCoverage
			}
			verified, e := coveragePublicLocal(ctx, tx, l, orgID)
			if e != nil {
				return r, expires, e
			}
			if verified {
				row.LocalID = l.LocalID
				r.LocallyVerified++
				if e = coverageEvidence(ctx, tx, g, &row, now, &docsLeft); e != nil {
					return r, expires, fmt.Errorf("coverage for granted repository %s: %w", v.ID, e)
				}
			}
		}
		if row.Accepted != nil {
			r.Accepted++
		}
		if row.Status == "complete" || row.Status == "complete_empty" {
			r.Complete++
			r.Files += int64(row.Accepted.FilesIndexed)
			r.Bytes += row.Accepted.BytesIndexed
		}
		r.Counts[row.Status]++
		r.Repositories = append(r.Repositories, row)
	}
	return r, expires, nil
}

func coverageID(id string) int64 {
	v, e := strconv.ParseInt(id, 10, 64)
	if e != nil || v <= 0 || strconv.FormatInt(v, 10) != id {
		return 0
	}
	return v
}

type coverageLocal struct {
	orgBinding
	LocalID     int64
	Owner, Name string
}

func coverageCatalog(ctx context.Context, tx *sql.Tx, ids, nodes, names map[string]bool) (map[string]coverageLocal, error) {
	out := map[string]coverageLocal{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, e := tx.QueryContext(ctx, `SELECT id, owner, name, full_name, coalesce(github_repo_id,''),
 CASE WHEN length(CAST(raw_json AS BLOB))<=? AND json_valid(raw_json) THEN
 (SELECT CASE WHEN count(*)=count(DISTINCT lower(key)) AND count(*)=sum(key=lower(key)) THEN coalesce(max(CASE WHEN key='node_id' THEN value END),'') WHEN count(*)=0 THEN '' END FROM json_each(raw_json) WHERE lower(key) IN ('node_id','full_name','id')) END,
 CASE WHEN length(CAST(raw_json AS BLOB))<=?1 AND json_valid(raw_json) THEN coalesce(json_extract(raw_json,'$.id'),'') END,
 CASE WHEN length(CAST(raw_json AS BLOB))<=?1 AND json_valid(raw_json) THEN coalesce(json_extract(raw_json,'$.full_name'),'') END
 FROM repositories LIMIT ?`, coverageMetaBytes, coverageCatalogLimit+1)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for n := 0; rows.Next(); n++ {
		var l coverageLocal
		var rawID, rawName string
		if n == coverageCatalogLimit {
			return nil, errors.New("local repository inventory exceeds coverage bound")
		}
		if e = rows.Scan(&l.LocalID, &l.Owner, &l.Name, &l.orgBinding.Name, &l.ID, &l.Node, &rawID, &rawName); e != nil {
			return nil, errCoverage
		}
		ni := names[strings.ToLower(l.orgBinding.Name)]
		if !ni && !ids[l.ID] && !nodes[l.Node] && !ids[rawID] && !names[strings.ToLower(rawName)] && !names[strings.ToLower(l.Owner+"/"+l.Name)] {
			continue
		}
		if _, dup := out[l.ID]; dup || !ni || !ids[l.ID] || !nodes[l.Node] || l.LocalID <= 0 {
			return nil, errCoverage
		}
		out[l.ID] = l
	}
	return out, rows.Err()
}
