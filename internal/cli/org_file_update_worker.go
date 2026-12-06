package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"sort"
	"strconv"
	"time"
)

type sourceFileCursor struct {
	Last [3]int64
	Slot int
}
type sourceFileTurn struct {
	cursor   sourceFileCursor
	repo     gh.OrgRepository
	priority int
}

func (a *App) nativeFileUpdateWorker(life context.Context, s *store.Store, w *orgWatch) {
	lease, ok := life.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease)
	if !ok || lease.file == nil || lease.store != s || lease.archive != s.Path() || s.DB().Stats().MaxOpenConnections != 1 || !nativeFilePageWrites || w.codeRoot == "" {
		return
	}
	var windowDue time.Time
	spent := time.Duration(0)
	cool := map[int64]time.Time{}
	for life.Err() == nil {
		wait := time.Second
		window, ok := w.nativeModelWindow()
		if ok {
			if windowDue != window.due {
				windowDue = window.due
				spent = 0
			}
			room := time.Until(window.due.Add(-orgPrimaryMargin))
			if room >= orgMinTurnWindow && spent < 12*time.Second {
				ctx, stop := context.WithTimeout(window.ctx, min(room, 25*time.Second))
				choice, err := nextSourceFileTurn(ctx, s, w, nativeModelRows(w), cool)
				r := choice.repo
				if err == nil && r.ID != 0 && w.expansion != nil && w.expansionReady(ctx, s) == nil && !w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
					outcome := ""
					active := time.Duration(0)
					// The same slot coordinates all native repo admissions, throttles and
					// ordinary code/history dispatches. Acquisitions share the archive's
					// sole writer and never start a separate authenticated collector.
					err = w.runSelected(ctx, context.WithValue(ctx, orgExpansionKindKey{}, orgOwnerStandingFile), s, r, func(bound context.Context) error {
						start := time.Now()
						defer func() { active = time.Since(start) }()
						bound, cut := context.WithTimeout(bound, min(8*time.Second, 12*time.Second-spent))
						defer cut()
						receipt, _ := json.Marshal(choice.cursor)
						if e := s.SetAnalyticsState(bound, "org_file_owner_cursor_v1:"+w.org, string(receipt)); e != nil {
							return e
						}
						var e error
						outcome, e = a.orgCodeStep(bound, s, w, r)
						return e
					})
					spent += active
					if err == nil {
						cool[r.ID] = time.Now().Add(3 * time.Second)
						wait = 250 * time.Millisecond
					} else {
						cool[r.ID] = time.Now().Add(6 * time.Second)
					}
					if a.Stderr != nil && outcome != "" {
						_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_file_owner_turn", "repository_id": fmt.Sprint(r.ID), "outcome": outcome})
					}
				}
				stop()
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-life.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}
func nextSourceFileTurn(ctx context.Context, s *store.Store, w *orgWatch, live []gh.OrgRepository, cool map[int64]time.Time) (sourceFileTurn, error) {
	var none sourceFileTurn
	mode, e := s.AnalyticsState(ctx, store.OrgCodePagingMode)
	if e != nil || mode != "enabled" || len(live) == 0 {
		return none, e
	}
	by := map[string]gh.OrgRepository{}
	for _, r := range live {
		by[strconv.FormatInt(r.ID, 10)] = r
	}
	rows, e := s.DB().QueryContext(ctx, `select r.github_repo_id,p.value,coalesce(m.value,''),coalesce(x.value,'') from analytics_collection_state p join repositories r on r.github_repo_id=substr(p.name,length('org_code_progress_v1:')+1) left join analytics_collection_state m on m.name='org_code_manifest_v1:'||r.github_repo_id left join analytics_collection_state x on x.name='org_code_page_v1:'||r.github_repo_id where p.name glob 'org_code_progress_v1:*'`)
	if e != nil {
		return none, e
	}
	var choices []sourceFileTurn
	now := time.Now()
	for rows.Next() {
		var id, raw, mraw, xraw string
		if e = rows.Scan(&id, &raw, &mraw, &xraw); e != nil {
			rows.Close()
			return none, e
		}
		r, ok := by[id]
		delete(by, id)
		if !ok || store.IsIncumbentOrgCodeRepo(id) || now.Before(cool[r.ID]) {
			continue
		}
		var p orgCodeProgress
		var m struct{ Branch, Commit string }
		var x struct{ Digest, Manifest string }
		if json.Unmarshal([]byte(raw), &p) != nil || p.Repository != binding(r) || mraw != "" && json.Unmarshal([]byte(mraw), &m) != nil || xraw != "" && json.Unmarshal([]byte(xraw), &x) != nil {
			continue
		}
		priority := 2
		switch {
		case x.Digest != "" && x.Digest == x.Manifest:
			priority = 0
		case (p.Status == "staging" || p.Status == "ready") && !p.Head.Empty && (m.Commit != p.Head.Commit || m.Branch != p.Head.Branch):
			priority = 1
		case !p.NextCheck.IsZero() && !now.Before(p.NextCheck):
			priority = 2
		default:
			continue
		}
		choices = append(choices, sourceFileTurn{repo: r, priority: priority})
	}
	for id, r := range by {
		if !store.IsIncumbentOrgCodeRepo(id) && !now.Before(cool[r.ID]) {
			choices = append(choices, sourceFileTurn{repo: r, priority: 2})
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil || len(choices) == 0 {
		return none, e
	}
	mark, e := s.AnalyticsState(ctx, "org_file_owner_cursor_v1:"+w.org)
	if e != nil {
		return none, e
	}
	var cur sourceFileCursor
	if mark != "" && (json.Unmarshal([]byte(mark), &cur) != nil || cur.Slot < 0 || cur.Slot >= 4) {
		return none, errors.New("invalid native file-source cursor")
	}
	order := [4]int{0, 1, 0, 2}
	for offset := 0; offset < len(order); offset++ {
		slot := (cur.Slot + offset) % len(order)
		priority := order[slot]
		var subset []sourceFileTurn
		for _, c := range choices {
			if c.priority == priority {
				subset = append(subset, c)
			}
		}
		if len(subset) == 0 {
			continue
		}
		sort.Slice(subset, func(i, j int) bool { return subset[i].repo.ID < subset[j].repo.ID })
		k := sort.Search(len(subset), func(i int) bool { return subset[i].repo.ID > cur.Last[priority] })
		choice := subset[k%len(subset)]
		cur.Slot = (slot + 1) % len(order)
		cur.Last[priority] = choice.repo.ID
		choice.cursor = cur
		return choice, nil
	}
	return none, nil
}
