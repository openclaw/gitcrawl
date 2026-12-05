package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/openai"
	"github.com/openclaw/gitcrawl/internal/store"
	"sort"
	"strconv"
	"time"
)

func nativeModelRows(w *orgWatch) []gh.OrgRepository {
	w.mu.RLock()
	defer w.mu.RUnlock()
	g := w.current
	until, e := time.Parse(time.RFC3339Nano, g.Expires)
	if w.publicationFailed || !g.Complete || e != nil || !time.Now().Add(4*time.Second).Before(until) {
		return nil
	}
	rows := make([]gh.OrgRepository, 0, len(g.Repositories))
	for _, r := range g.Repositories {
		id, e := strconv.ParseInt(r.ID, 10, 64)
		if e != nil {
			return nil
		}
		rows = append(rows, gh.OrgRepository{ID: id, NodeID: r.Node, FullName: r.Name})
	}
	return rows
}

// Only the ordinary analytics lease starts these network consumers. They share
// its one physical SQLite writer. Neither HTTP wait reserves a database
// transaction. Grant withdrawal serializes outbound disclosure and settlement.
func (a *App) nativeModelWorker(ctx context.Context, s *store.Store, w *orgWatch, summaries bool) {
	lease, ok := ctx.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease)
	if !ok || lease.store != s || lease.file == nil || lease.archive != s.Path() || s.DB().Stats().MaxOpenConnections != 1 {
		return
	}
	ctx = context.WithValue(ctx, nativeLiveModelKey{}, w)
	var nextInventory time.Time
	for ctx.Err() == nil {
		rows := nativeModelRows(w)
		delay := time.Second
		window, admitted := w.nativeModelWindow()
		if len(rows) > 0 && admitted && time.Until(window.due.Add(-orgPrimaryMargin)) >= orgMinTurnWindow {
			if summaries {
				progressed, e := a.nativeSummaryCycle(ctx, s, w, rows)
				if e == nil && progressed {
					delay = 40 * time.Millisecond
				} else {
					delay = 3 * time.Second
				}
			} else {
				now := time.Now()
				if cfg, e := config.LoadRuntime(a.configPath); e == nil {
					if manifest, e := orgPolicySet(cfg, w); e == nil {
						if allowed, e := admittedNativeSummaryIDs(window.ctx, s, manifest, rows); e == nil {
							_ = s.AdvanceOrgEmbeddingProofChanges(window.ctx, w.org, manifest.Epoch, manifest.Generation, allowed)
						}
					}
				}
				if nativeModelQueuePending(window.ctx, s, now.Add(time.Second)) || !now.Before(nextInventory) {
					a.orgModelIdle(context.WithValue(window.ctx, nativeLiveModelKey{}, w), s, w, rows, window.due)
					nextInventory = time.Now().Add(15 * time.Second)
				}
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
func (a *App) nativeSummaryCycle(ctx context.Context, s *store.Store, w *orgWatch, live []gh.OrgRepository) (bool, error) {
	window, ok := w.nativeModelWindow()
	if !ok {
		return false, errNativeModelWindow
	}
	lifetime := ctx
	ctx = context.WithValue(window.ctx, nativeLiveModelKey{}, w)
	cfg, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return false, e
	}
	m, e := orgPolicySet(cfg, w)
	if e != nil || m.SummaryEndpoint != openai.ClawRouterNativeBase+"/responses" || m.SummaryModel == "" {
		return false, e
	}
	scopes, e := admittedNativeSummaryIDs(ctx, s, m, live)
	if e != nil {
		return false, e
	}
	if e = s.AdvanceOrgSummaryDependencies(ctx, m.Epoch, m.Generation, scopes); e != nil {
		return false, e
	}
	cooldown := "org_native_summary_cooldown_v1:" + w.org
	until, e := orgNotBefore(ctx, s, cooldown)
	if e != nil || time.Now().Before(until) {
		return false, e
	}
	eligible := map[int64]gh.OrgRepository{}
	for _, r := range live {
		eligible[r.ID] = r
	}
	lastKey := "org_native_summary_last_v1:" + w.org
	raw, e := s.AnalyticsState(ctx, lastKey)
	if e != nil {
		return false, e
	}
	var last int64
	if raw != "" {
		last, e = strconv.ParseInt(raw, 10, 64)
		if e != nil {
			return false, e
		}
	}
	start := sort.Search(len(m.Entries), func(i int) bool { return coverageID(m.Entries[i].ID) > last })
	// One submitted generation per fair rotation. Empty/ineligible jobs are
	// retired with their exact version, so idle source reads never scan history.
	for i := 0; i < len(m.Entries); i++ {
		if e = ctx.Err(); e != nil {
			return false, e
		}
		entry := m.Entries[(start+i)%len(m.Entries)]
		r, ok := eligible[coverageID(entry.ID)]
		if !ok || r.NodeID != entry.Node || r.FullName != entry.Repository || !w.allowActor(r.NodeID, r.FullName) {
			continue
		}
		var id int64
		e = s.DB().QueryRowContext(ctx, "select id from repositories where github_repo_id=? and full_name=?", entry.ID, entry.Repository).Scan(&id)
		if e != nil {
			continue
		}
		owner, e := a.sourceSummaryOwner(ctx, s, cfg, id)
		if e != nil {
			continue
		}
		job, e := s.OrgSummaryNext(ctx, owner.profile, owner.authorize)
		if e != nil {
			owner.fence.Close()
			continue
		}
		if job.Number == 0 {
			owner.fence.Close()
			continue
		}
		if e = s.SetAnalyticsState(ctx, lastKey, entry.ID); e != nil {
			owner.fence.Close()
			return false, e
		}
		result, e := owner.one(lifetime, job.Number, false)
		if e == nil && result.State != "in_flight" {
			e = s.CompleteOrgSummaryJob(ctx, owner.profile, job, result.State, owner.authorize)
		}
		owner.fence.Close()
		if e != nil {
			var api *openai.APIError
			status := 0
			var pause time.Duration
			if errors.As(e, &api) {
				status = api.Status
				pause = api.RetryAfter
			}
			if result.Requests > 0 {
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_summary_deferred", "repository_id": entry.ID, "number": job.Number, "provider_requests": result.Requests, "http_status": status, "provider_retry_seconds": pause.Seconds()})
			}
			return false, e
		}
		if result.Requests > 0 || result.State == "reused" {
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_summary_turn", "repository_id": entry.ID, "number": job.Number, "status": result.State, "provider_requests": result.Requests, "revision_id": result.Revision, "model": result.Model})
		}
		return result.State != "in_flight", nil
	}
	return false, nil
}
func (a *App) runSourceSummary(ctx context.Context, cfg config.Config, name string, opts summarizeOptions) (summaryResult, error) {
	result := summaryResult{Repository: name, Model: cfg.OpenAI.SummaryModel, Kind: store.SummaryKindLLMKey, Status: "success"}
	if opts.IncludeClosed {
		return result, errors.New("this source summary authorization covers open conversations")
	}
	if cfg.Remote.Enabled() || cfg.OpenAI.SummaryBaseURL != openai.ClawRouterNativeBase {
		return result, errors.New("explicit native Responses source route required")
	}
	if _, portable, err := portableStoreRoot(ctx, cfg.DBPath); err != nil || portable {
		return result, errors.New("native local source is required for this summary route")
	}
	ro, e := store.OpenReadOnly(ctx, cfg.DBPath)
	if e != nil {
		return result, e
	}
	selected, e := ro.RepositoryByFullName(ctx, name)
	if e == nil {
		var owner *nativeSummaryOwner
		owner, e = a.sourceSummaryOwner(ctx, ro, cfg, selected.ID)
		if e == nil {
			owner.fence.Close()
		}
	}
	ro.Close()
	if e != nil {
		return result, e
	}
	s, e := store.OpenWritableWithoutMigration(ctx, cfg.DBPath)
	if e != nil {
		return result, e
	}
	defer s.Close()
	repo, e := s.RepositoryByFullName(ctx, name)
	if e != nil {
		return result, e
	}
	owner, e := a.sourceSummaryOwner(ctx, s, cfg, repo.ID)
	if e != nil {
		return result, e
	}
	defer owner.fence.Close()
	var numbers []int
	if opts.Number != 0 {
		numbers = []int{opts.Number}
	} else {
		ts, e := s.ListSummaryTasks(ctx, store.SummaryTaskOptions{UseImmutableSourceEvidence: true, RepoID: repo.ID, Provider: "openai", Model: cfg.OpenAI.SummaryModel, SummaryKind: store.SummaryKindLLMKey, PromptVersion: store.SummaryPromptVersionV1, Limit: opts.Limit, Force: opts.Force})
		if e != nil {
			return result, e
		}
		for _, t := range ts {
			numbers = append(numbers, t.Number)
		}
	}
	for _, number := range numbers {
		r, e := owner.one(ctx, number, opts.Force)
		if e != nil {
			var api *openai.APIError
			status := 0
			if errors.As(e, &api) {
				status = api.Status
			}
			return result, fmt.Errorf("source summary deferred (HTTP %d, submitted %d)", status, r.Requests)
		}
		if r.Requests > 0 {
			result.Selected++
		}
		if r.State == "summarized" {
			result.Summarized++
		}
	}
	return result, nil
}

func admittedNativeSummaryIDs(ctx context.Context, s *store.Store, m nativePolicyManifest, live []gh.OrgRepository) (map[int64]bool, error) {
	byID := make(map[string]nativePolicyEntry, len(m.Entries))
	for _, e := range m.Entries {
		byID[e.ID] = e
	}
	public := make(map[string]gh.OrgRepository, len(live))
	for _, r := range live {
		public[strconv.FormatInt(r.ID, 10)] = r
	}
	rows, e := s.DB().QueryContext(ctx, "select value from analytics_collection_state where name glob 'native_embed_inbox_v1:p:*' limit 1025")
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	allowed := map[int64]bool{}
	for rows.Next() {
		var raw string
		var en struct{ Policy store.InboxPolicy }
		if rows.Scan(&raw) != nil || json.Unmarshal([]byte(raw), &en) != nil {
			return nil, errors.New("invalid native enrollment")
		}
		p := en.Policy
		entry, ok := byID[p.ProviderID]
		r, valid := public[p.ProviderID]
		if ok && valid && p.OrgID == m.OrgID && p.ProviderID == entry.ID && p.NodeID == entry.Node && p.Repository == entry.Repository && p.ApprovalDigest == entry.SHA256 && r.NodeID == entry.Node && r.FullName == entry.Repository {
			allowed[p.RepoID] = true
		}
	}
	return allowed, rows.Err()
}
