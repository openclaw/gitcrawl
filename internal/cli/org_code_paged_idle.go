package cli

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Give verified local pages extra otherwise-idle time, preserving the
// primary safety margin and a share of spare time for changed model inputs.
// No transport is invoked unless a current, complete local generation exists.
func (a *App) orgPreparedIdle(ctx context.Context, s *store.Store, w *orgWatch, rows []gh.OrgRepository, due time.Time) {
	if due.IsZero() {
		return
	}
	now := time.Now()
	spare := due.Add(-orgPrimaryMargin).Sub(now)
	if spare < 2*orgMinTurnWindow {
		return
	}
	end := now.Add(min(40*time.Second, spare/2))
	wave, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	mode, e := s.AnalyticsState(wave, store.OrgCodePagingMode)
	if e != nil || !nativeFilePageWrites || mode != "enabled" {
		return
	}
	key := "org_file_publish_last_id_v1:" + w.org
	old, e := s.AnalyticsState(wave, key)
	if e != nil {
		return
	}
	var last int64
	if old != "" {
		last, e = strconv.ParseInt(old, 10, 64)
		if e != nil {
			return
		}
	}
	order, e := orgCodeOrder(rows, last)
	if e != nil {
		return
	}
	scope := "public-org/" + strconv.FormatInt(w.orgID, 10) + "/" + w.archiveIdentity
	root := filepath.Join(filepath.Dir(w.codeRoot), "org-code-prepared-v1")
	// A fully staged peer needs only a fresh authenticated confirmation and
	// atomic switch. Let such peers return their first visible result promptly.
	readyRows, e := s.DB().QueryContext(wave, "select name from analytics_collection_state where name glob 'org_code_page_v1:*' and case when json_valid(value) then json_extract(value,'$.Digest')=json_extract(value,'$.Manifest') else 0 end")
	if e != nil {
		return
	}
	finished := map[string]bool{}
	for readyRows.Next() {
		var name string
		if e = readyRows.Scan(&name); e != nil {
			readyRows.Close()
			return
		}
		finished[strings.TrimPrefix(name, "org_code_page_v1:")] = true
	}
	e = readyRows.Err()
	readyRows.Close()
	if e != nil {
		return
	}
	sort.SliceStable(order, func(i, j int) bool {
		return finished[strconv.FormatInt(order[i].ID, 10)] && !finished[strconv.FormatInt(order[j].ID, 10)]
	})
	progressed := true
	for progressed && time.Until(end) >= orgMinTurnWindow {
		progressed = false
		for _, repo := range order {
			if time.Until(end) < orgMinTurnWindow || wave.Err() != nil || w.expansionReady(wave, s) != nil || w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
				return
			}
			id := strconv.FormatInt(repo.ID, 10)
			if store.IsIncumbentOrgCodeRepo(id) {
				continue
			}
			v, e := s.AnalyticsState(wave, "org_code_progress_v1:"+id)
			if e != nil {
				return
			}
			var p orgCodeProgress
			if v == "" || json.Unmarshal([]byte(v), &p) != nil || p.Repository != binding(repo) || p.Head.Empty {
				continue
			}
			if p.Status != "staging" && p.Status != "ready" {
				continue
			}
			head := orgcode.Head{RepoID: id, NodeID: repo.NodeID, FullName: repo.FullName, Branch: p.Head.Branch, Commit: p.Head.Commit, Tree: p.Head.Tree}
			ready, e := orgcode.OpenCompletePrepared(wave, root, scope, head)
			if e != nil || ready == nil {
				continue
			}
			ready.Close()
			if e = s.SetAnalyticsState(wave, key, id); e != nil {
				return
			}
			before, e := s.AnalyticsState(wave, "org_code_page_v1:"+id)
			if e != nil {
				return
			}
			turn, stop := context.WithTimeout(wave, 8*time.Second)
			var outcome string
			e = w.runSelected(wave, context.WithValue(turn, orgExpansionKindKey{}, orgOwnerPublication), s, repo, func(bound context.Context) error {
				var err error
				outcome, err = a.orgCodeStep(bound, s, w, repo)
				return err
			})
			stop()
			if e != nil && (gh.IsRateLimited(e) || !gh.OrgRetryAt(e, time.Now()).IsZero()) {
				return
			}
			after, readErr := s.AnalyticsState(wave, "org_code_page_v1:"+id)
			if readErr != nil {
				return
			}
			if after != before || outcome == "accepted" {
				progressed = true
			}
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "org_code_paged_turn", "repository_id": id, "outcome": outcome, "progress": after != before})
		}
		// A single busy peer can use another sealed local page after the others
		// had a turn; a failed/unchanged pass never spins.
		if progressed {
			sort.SliceStable(order, func(i, j int) bool { return order[i].ID < order[j].ID })
		}
	}
}
