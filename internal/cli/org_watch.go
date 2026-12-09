package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Keep the reader's current public allowlist separate from historical bindings.
// IDs are decimal strings so every consumer can compare them losslessly.
type orgBinding struct {
	ID   string `json:"github_repo_id"`
	Node string `json:"node_id"`
	Name string `json:"full_name"`
}
type orgGrant struct {
	orgBinding
	Visibility string `json:"visibility"`
	Membership string `json:"membership"`
}
type orgPublicSnapshot struct {
	Schema       string     `json:"schema"`
	Complete     bool       `json:"complete"`
	OrgLogin     string     `json:"org_login"`
	OrgID        string     `json:"org_id"`
	Generation   string     `json:"generation"`
	Expires      string     `json:"expires_at"`
	Observed     string     `json:"observed_at"`
	Repositories []orgGrant `json:"repositories"`
}

func binding(r gh.OrgRepository) orgBinding {
	return orgBinding{strconv.FormatInt(r.ID, 10), r.NodeID, r.FullName}
}
func (b orgBinding) overlaps(v orgBinding) bool {
	return b.ID == v.ID || b.Node == v.Node || strings.EqualFold(b.Name, v.Name)
}

const orgFreshness = 5 * time.Minute
const orgSliceBudget = 25 * time.Second

// Conservative ceiling for one-shot runs and unknown headroom.
const orgSlicesPerPoll = 16

type orgWatch struct {
	finite             *finiteHistory
	expansionOwner     atomic.Uint32
	historyActivity    *gh.OrgHistoryActivity
	eventOutput        io.Writer
	sharedModelWorkers bool
	sharedFileWorker   bool
	modelWindows       nativeModelWindows
	summaryRetryMu     sync.Mutex
	summaryRetryUntil  time.Time
	modelRetryUntil    time.Time
	codeRoot           string            // empty unless operator explicitly enables org code in this owner
	catalogBudget      *orgCatalogBudget // belongs to one read-only preflight or one-shot grant
	org, primary       string
	orgID              int64
	installed          map[int64]bool
	expansion          *gh.Client // shared by expansion history and actor workers
	mu                 sync.RWMutex
	current            orgPublicSnapshot
	fence              *orgReleaseFence
	pinEstablished     bool
	archiveIdentity    string
	publicationFailed  bool
	expansionOnce      sync.Once
	expansionSlot      chan struct{} // context-cancellable admission shared by history and actors
	retryMu            sync.Mutex    // flagship can announce a throttle while expansion is in flight
	pendingRetry       time.Time     // retain an unpersisted deadline on a storage failure
}

func (w *orgWatch) set(v orgPublicSnapshot) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.transitionFiniteGrant(w.current, v, false)
	w.current = v
}
func (w *orgWatch) allowActor(node, name string) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	at, e := time.Parse(time.RFC3339Nano, w.current.Observed)
	if w.publicationFailed || !w.current.Complete || e != nil || time.Since(at) < 0 || time.Since(at) > orgFreshness {
		return false
	}
	for _, v := range w.current.Repositories {
		if v.Node == node && v.Name == name {
			return true
		}
	}
	return false
}

const orgDispatchPinKey = "org_watch_dispatch_fence_v1"

type orgAuthorityPin struct {
	orgFencePin
	ArchiveIdentity string `json:"archive_identity"`
}

// The stable lock belongs to the archive, not a transient collector PID or an
// organization login. A committed pin can never be silently re-created.
func (w *orgWatch) prepareReleaseFence(ctx context.Context, s *store.Store) error {
	identity, e := orgArchiveIdentity(s.Path())
	if e != nil {
		return e
	}
	raw, e := s.AnalyticsState(ctx, orgDispatchPinKey)
	if e != nil {
		return e
	}
	var prior *orgFencePin
	if raw != "" {
		var pin orgAuthorityPin
		if json.Unmarshal([]byte(raw), &pin) != nil || pin.ArchiveIdentity != identity || pin.Contract != orgFenceContract || pin.Dev == "" || pin.Ino == "" {
			return errors.New("invalid archive dispatch fence pin")
		}
		prior = &pin.orgFencePin
	}
	w.fence, e = openOrgReleaseFence(ctx, s.Path(), prior)
	w.archiveIdentity = identity
	w.pinEstablished = prior != nil
	return e
}
func (w *orgWatch) storeSnapshot(ctx context.Context, s *store.Store, v orgPublicSnapshot) error {
	return w.publishAuthority(ctx, s, v, "")
}
func (w *orgWatch) publishAuthority(ctx context.Context, s *store.Store, v orgPublicSnapshot, bindings string) (err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if claim, ok := ctx.Value(finiteWithdrawalKey{}).(finiteWithdrawal); ok {
		transition, _ := ctx.Value(orgWithdrawalTransitionKey{}).(*orgWithdrawalTransition)
		if transition == nil || transition.Target != binding(claim.repo) || w.finite == nil || w.finite.epochs[claim.repo.ID] != claim.epoch || !finiteMember(w.current, claim.repo) {
			return nil
		}
	}
	previous, wasFailed := w.current, w.publicationFailed
	defer func() {
		w.transitionFiniteGrant(previous, w.current, wasFailed || err != nil)
		w.publicationFailed = err != nil
	}()
	if w.fence == nil {
		return errors.New("public grant publication requires archive dispatch fence")
	}
	if transition, _ := ctx.Value(orgWithdrawalTransitionKey{}).(*orgWithdrawalTransition); transition != nil {
		// Derive a negative update from the latest source snapshot while holding
		// the publication mutex. A parallel denial may already have removed a peer.
		v = w.current
		v.Repositories = make([]orgGrant, 0, len(w.current.Repositories))
		for _, entry := range w.current.Repositories {
			if entry.orgBinding == transition.Target {
				transition.WasPresent = true
				continue
			}
			v.Repositories = append(v.Repositories, entry)
		}
	}
	key := "org_watch_public_v1:" + w.org
	v.Schema = "gitcrawl.org-public-grants.v1"
	v.OrgID = strconv.FormatInt(w.orgID, 10)
	v.OrgLogin = w.org
	// An exact in-process no-op cannot extend expiry. The normal three-minute
	// census cache likewise needs no lock. A renewed deadline IS a mutation.
	v.Generation = w.current.Generation
	if w.pinEstablished && !w.publicationFailed && bindings == "" && (reflect.DeepEqual(v, w.current) || (!v.Complete && !w.current.Complete && len(v.Repositories) == 0 && len(w.current.Repositories) == 0 && v.Generation != "")) {
		return w.fence.Validate()
	}
	defer gh.BeginOrgPrimaryStage(ctx, "primary_grant_publication")()
	var expired bool
	preceding := ""
	if err = w.fence.WithPublication(ctx, func(bound context.Context) error {
		return withOrgAuthorityTx(bound, s, func(tx *store.Store) error {
			identity, e := orgArchiveIdentity(s.Path())
			if e != nil || identity != w.archiveIdentity {
				return errors.New("archive identity changed before grant commit")
			}
			pin := orgAuthorityPin{w.fence.Pin(), identity}
			encoded, e := json.Marshal(pin)
			if e != nil {
				return e
			}
			prior, e := tx.AnalyticsState(bound, orgDispatchPinKey)
			if e != nil {
				return e
			}
			if prior != "" && prior != string(encoded) || prior == "" && w.pinEstablished {
				return errors.New("archive dispatch fence changed during publication")
			}
			if prior == "" {
				if e = tx.SetAnalyticsState(bound, orgDispatchPinKey, string(encoded)); e != nil {
					return e
				}
			}
			previous, e := tx.AnalyticsState(bound, key)
			if e != nil {
				return e
			}
			n := int64(0)
			if previous != "" {
				var old orgPublicSnapshot
				if json.Unmarshal([]byte(previous), &old) != nil || old.Schema != v.Schema || old.OrgID != v.OrgID {
					return errors.New("invalid prior organization grant authority")
				}
				n, e = strconv.ParseInt(old.Generation, 10, 64)
				if e != nil || n <= 0 || n == 1<<63-1 {
					return errors.New("invalid prior organization generation")
				}
			}
			if bindings != "" {
				if e = tx.SetAnalyticsState(bound, "org_watch_bindings_v1:"+w.org, bindings); e != nil {
					return e
				}
			}
			// Discovery may have been fresh before waiting for readers but no
			// longer qualify at commit. Persist no positive entry in that case.
			if v.Complete {
				now := time.Now().UTC()
				at, ae := time.Parse(time.RFC3339Nano, v.Observed)
				until, ue := time.Parse(time.RFC3339Nano, v.Expires)
				if ae != nil || ue != nil || at.After(now) || !until.After(now) || until.Sub(at) > orgFreshness {
					expired = true
					v.Complete = false
					v.Observed = now.Format(time.RFC3339Nano)
					v.Expires = v.Observed
					v.Repositories = []orgGrant{}
				}
			}
			preceding = strconv.FormatInt(n, 10)
			v.Generation = strconv.FormatInt(n+1, 10)
			raw, e := json.Marshal(v)
			if e != nil {
				return e
			}
			return tx.SetAnalyticsState(bound, key, string(raw))
		})
	}); err != nil {
		return err
	}
	w.pinEstablished = true
	w.current = v
	if transition, _ := ctx.Value(orgWithdrawalTransitionKey{}).(*orgWithdrawalTransition); transition != nil {
		transition.Before, transition.After = preceding, v.Generation
	}
	if expired {
		return errors.New("organization inventory expired before fenced publication")
	}
	return nil
}
func (w *orgWatch) revoke(ctx context.Context, s *store.Store, r gh.OrgRepository, causes ...error) error {
	transition := orgWithdrawalTransition{Target: binding(r)}
	publicationErr := w.storeSnapshot(context.WithValue(ctx, orgWithdrawalTransitionKey{}, &transition), s, orgPublicSnapshot{})
	if transition.WasPresent && transition.After != "" && transition.Before != transition.After {
		var reason error
		if len(causes) == 1 {
			reason = causes[0]
		} else {
			reason = errors.Join(causes...)
		}
		w.rememberWithdrawal(ctx, s, r, transition.Before, transition.After, reason)
	}
	return publicationErr
}
func (w *orgWatch) reconcile(ctx context.Context, s *store.Store, rows []gh.OrgRepository, at time.Time) ([]gh.OrgRepository, error) {
	key := "org_watch_bindings_v1:" + w.org
	var prior []orgBinding
	raw, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return nil, e
	}
	if raw != "" {
		if e = json.Unmarshal([]byte(raw), &prior); e != nil {
			return nil, e
		}
	}
	// Also guard migration from single-target stores that have no org bindings yet.
	existing, e := s.ListRepositories(ctx)
	if e != nil {
		return nil, e
	}
	var archive []orgBinding
	for _, v := range existing {
		var meta struct {
			Node       string      `json:"node_id"`
			ID         json.Number `json:"id"`
			Name       string      `json:"full_name"`
			Private    *bool       `json:"private"`
			Visibility *string     `json:"visibility"`
		}
		ok := json.Unmarshal([]byte(v.RawJSON), &meta) == nil && meta.ID.String() == v.GitHubRepoID && meta.Name == v.FullName && meta.Private != nil && !*meta.Private && (meta.Visibility == nil || *meta.Visibility == "public")
		if !ok {
			meta.Node = ""
		}
		archive = append(archive, orgBinding{v.GitHubRepoID, meta.Node, v.FullName})
	}
	accepted := []gh.OrgRepository{}
	snap := orgPublicSnapshot{Complete: true, Observed: at.UTC().Format(time.RFC3339Nano), Expires: at.Add(orgFreshness).UTC().Format(time.RFC3339Nano), Repositories: []orgGrant{}}
	changed := false
	for _, r := range rows {
		b := binding(r)
		conflict, known, existingPrimary := false, false, false
		for _, p := range archive {
			if b.overlaps(p) {
				conflict = conflict || b != p
				existingPrimary = existingPrimary || b == p
			}
		}
		for _, p := range prior {
			if b.overlaps(p) {
				conflict = conflict || b != p
				known = known || b == p
			}
		}
		if conflict || (strings.EqualFold(b.Name, w.primary) && !existingPrimary) {
			continue
		}
		if !known {
			prior = append(prior, b)
			changed = true
		}
		accepted = append(accepted, r)
		membership := "public_org"
		if w.installed[r.ID] {
			membership = "installation"
		}
		snap.Repositories = append(snap.Repositories, orgGrant{b, "public", membership})
	}
	sort.Slice(accepted, func(i, j int) bool { return accepted[i].ID < accepted[j].ID })
	bindings := ""
	if changed {
		raw, e := json.Marshal(prior)
		if e != nil {
			return nil, e
		}
		bindings = string(raw)
	}
	return accepted, w.publishAuthority(ctx, s, snap, bindings)
}

// Keep the existing, explicitly selected flagship live even if directory reads
// fail. The old archive supplies identity only, never visibility: the current
// managed credential must confirm public visibility before inclusion.
func retainedPrimary(ctx context.Context, s *store.Store, name string) (gh.OrgRepository, error) {
	v, e := s.RepositoryByFullName(ctx, name)
	if e != nil {
		return gh.OrgRepository{}, e
	}
	var raw struct {
		Node string `json:"node_id"`
	}
	if e = json.Unmarshal([]byte(v.RawJSON), &raw); e != nil {
		return gh.OrgRepository{}, e
	}
	id, e := strconv.ParseInt(v.GitHubRepoID, 10, 64)
	return gh.OrgRepository{ID: id, NodeID: raw.Node, FullName: v.FullName}, e
}
func (a *App) orgPoll(ctx context.Context, s *store.Store, c *gh.Client, w *orgWatch, owner, repo string) error {
	return a.orgPollBefore(ctx, s, c, w, owner, repo, time.Time{})
}

// Acquire a fresh account-bound census from the same real producer. At
// startup this precedes archive-wide actor seeding; ordinary polls then
// renew with room for acquisition and any managed file-owner handoff.
func (a *App) orgCoverageMembership(ctx context.Context, s *store.Store, c *gh.Client, w *orgWatch) ([]gh.OrgRepository, error, error) {
	ctx = gh.WithOrgID(ctx, w.orgID)
	at := time.Now()
	var rows []gh.OrgRepository
	var discoveryErr error
	w.mu.RLock()
	cached := w.current
	if w.publicationFailed {
		cached.Complete = false
	}
	w.mu.RUnlock()
	observed, te := time.Parse(time.RFC3339Nano, cached.Observed)
	if cached.Complete && te == nil && time.Since(observed) >= 0 && time.Since(observed) < 90*time.Second {
		for _, g := range cached.Repositories {
			id, _ := strconv.ParseInt(g.ID, 10, 64)
			rows = append(rows, gh.OrgRepository{ID: id, NodeID: g.Node, FullName: g.Name})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	} else {
		var candidates []gh.OrgRepository
		var member map[int64]bool
		key := "org_watch_census_not_before_v1:" + w.org
		until, e := orgNotBefore(ctx, s, key)
		if e != nil {
			return nil, discoveryErr, e
		}
		if at.Before(until) {
			discoveryErr = errors.New("organization census rate-limit wait")
		} else {
			candidates, member, _, _, discoveryErr = c.OrgCandidates(ctx, w.org)
			if retry := gh.OrgRetryAt(discoveryErr, time.Now()); retry.After(time.Now()) {
				if e = s.SetAnalyticsState(ctx, key, retry.UTC().Format(time.RFC3339Nano)); e != nil {
					return nil, discoveryErr, e
				}
			}
		}
		if gh.IsFiniteProviderCooldown(discoveryErr) {
			return nil, discoveryErr, discoveryErr
		}
		if discoveryErr == nil && time.Since(at) < orgFreshness {
			w.installed = member
			rows, e = w.reconcile(ctx, s, candidates, at)
			if e != nil {
				return nil, discoveryErr, e
			}
		} else {
			fmt.Fprintln(a.Stderr, `{"event":"org_watch_discovery_deferred"}`)
			if e = w.storeSnapshot(ctx, s, orgPublicSnapshot{Complete: false, Observed: at.UTC().Format(time.RFC3339Nano), Expires: at.UTC().Format(time.RFC3339Nano), Repositories: []orgGrant{}}); e != nil {
				return nil, discoveryErr, e
			}
		}
	}
	return rows, discoveryErr, nil
}

func (a *App) orgPollBefore(ctx context.Context, s *store.Store, c *gh.Client, w *orgWatch, owner, repo string, due time.Time) error {
	releasePrimary := func() {}
	if w.finite != nil {
		w.finite.primary.Lock()
		w.finite.primaryTurn.Add(1)
		if !due.IsZero() {
			w.finite.nextPrimary.Store(due.UnixNano())
		}
		var once sync.Once
		releasePrimary = func() { once.Do(w.finite.primary.Unlock) }
		defer releasePrimary()
	}
	w.historyActivity.Phase("primary", "")
	defer w.historyActivity.Phase("awaiting_poll", "")
	ctx = gh.WithOrgHistoryActivity(ctx, w.historyActivity)
	if w.sharedModelWorkers || w.sharedFileWorker {
		w.setNativeModelWindow(ctx, time.Time{})
	}
	ctx = gh.WithOrgID(ctx, w.orgID)
	primaryCtx := gh.WithPrimaryHTTPActivity(ctx, w.historyActivity)
	w.historyActivity.Phase("primary_census", "")
	rows, discoveryErr, e := a.orgCoverageMembership(primaryCtx, s, c, w)
	if e != nil {
		return e
	}
	w.historyActivity.Phase("primary_confirmation", "")
	pinned, err := retainedPrimary(primaryCtx, s, w.primary)
	if err == nil {
		err = c.ConfirmOrgPrimary(primaryCtx, pinned)
	}
	if gh.IsFiniteProviderCooldown(err) {
		releasePrimary()
		w.notePrimaryThrottle(err)
		return w.flushPrimaryThrottle(ctx, s, err)
	}
	providerThrottle := w.notePrimaryThrottle(err)
	var primary gh.OrgRepository
	others := make([]gh.OrgRepository, 0, len(rows))
	for _, r := range rows {
		if r.FullName == w.primary {
			primary = r
		} else {
			others = append(others, r)
		}
	}
	w.historyActivity.Phase("primary_collection", "")
	var primaryErr error
	if len(rows) == 0 && discoveryErr != nil && err == nil {
		primary = pinned
	}
	if primary.ID == 0 {
		primaryErr = errors.Join(errors.New("primary repository lacks verified public identity"), err)
	} else if (primary == pinned || pinned.ID == 0) && gh.OrgConfirmationInterruption(err) != nil {
		// Stop this poll without changing the prior census or its expiry.
		primaryErr = fmt.Errorf("primary confirmation interrupted: %w", err)
	} else if err != nil || primary != pinned {
		primaryErr = errors.Join(errors.New("primary confirmation failed"), err, w.revoke(primaryCtx, s, primary, scopeAssertion("primary_repository_confirmation", "repository", nil, err)))
	} else {
		primaryErr, err = a.orgPrimaryCycle(primaryCtx, s, c, w, primary, owner, repo)
		providerThrottle = w.notePrimaryThrottle(primaryErr)
	}
	// The existing handoff consumers interpret this event as the primary receipt.
	// Never emit it for an expansion slice or while the primary is unconfirmed.
	if gh.IsOrgIdentityError(primaryErr) && err == nil {
		primaryErr = errors.Join(primaryErr, w.revoke(primaryCtx, s, primary, scopeAssertion("primary_sync", "unresolved", nil, primaryErr)))
	}
	releasePrimary()
	w.historyActivity.Phase("post_primary", "")
	a.analyticsUpdateLog(primaryErr)
	if providerThrottle {
		return w.flushPrimaryThrottle(ctx, s, primaryErr)
	}
	var limited *gh.RateLimitReserveError
	if errors.As(primaryErr, &limited) || gh.IsRateLimited(primaryErr) || !gh.OrgRetryAt(primaryErr, time.Now()).IsZero() {
		return primaryErr
	}
	if e := w.expansionReady(ctx, s); e != nil {
		return errors.Join(primaryErr, discoveryErr, e)
	}
	if w.expansion == nil {
		w.expansion = c.OrgExpansionClient()
	}
	expansion := w.expansion
	if (w.sharedModelWorkers || w.sharedFileWorker) && primaryErr == nil && discoveryErr == nil && !due.IsZero() {
		w.setNativeModelWindow(ctx, due)
	}
	// An authenticated source run with a ready model backlog gets one bounded
	// opportunity before adaptive history can consume the spare window. The
	// existing history slice and actual primary safety margin always remain.
	if lease, ok := ctx.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease); ok && !w.sharedModelWorkers && lease.modelConfigured && primaryErr == nil && discoveryErr == nil {
		if modelDue, ok := orgModelBeforeHistory(time.Now(), due); ok && nativeModelQueuePending(ctx, s, modelDue.Add(-orgPrimaryMargin)) {
			a.orgModelIdle(ctx, s, w, rows, modelDue)
		}
	}
	// Meter only selected history, never the flagship or independent actor calls.
	w.historyActivity.Phase("main_history", "")
	if primaryErr == nil && discoveryErr == nil && w.sharedModelWorkers && !due.IsZero() {
		ctx = context.WithValue(ctx, orgRecentMaintenanceKey{}, true)
	}
	metered, meter := gh.WithOrgQuotaMeter(ctx)
	start := time.Now()
	plan := orgPace{start: start, due: due, headroom: expansion.OrgExpansionDecision}
	run := func(step context.Context, r gh.OrgRepository) error { return a.orgSelectedTurn(ctx, step, s, w, r) }
	var initial orgPaceStats
	if primaryErr == nil && discoveryErr == nil && w.sharedModelWorkers && !due.IsZero() {
		initial, e = a.closedCohortSlot(metered, s, w, others, plan, run)
	}
	deferFixed := a.localClosedSlotError(ctx, e)
	if deferFixed {
		e = nil
	}
	plan.priorTurns = initial.turns
	var stats orgPaceStats
	if e == nil {
		stats, e = plan.turns(metered, s, "org_watch_last_id_v1:"+w.org, others, run)
	}
	stats.turns += initial.turns
	stats.fixedSteps += initial.fixedSteps
	stats.applied += initial.applied
	stats.hydrationParents += initial.hydrationParents
	stats.graphQL += initial.graphQL
	stats.backing += initial.backing
	stats.confirm += initial.confirm
	stats.apply += initial.apply
	if initial.turns > 0 {
		stats.backlogTurns += initial.turns
	}

	// The preceding accepted native content and current quota observation can
	// fund a pair before optional file work consumes the remaining window.
	if w.sharedModelWorkers && primaryErr == nil && discoveryErr == nil && e == nil && !due.IsZero() && stats.stop != "primary_due" && stats.stop != "protected_reserve" && orgMaxIdleTurns-stats.turns >= 2 {
		now := time.Now()
		core, gql, available, proof := expansion.OrgExpansionDecision(now)
		if available && min(core, gql) >= 128 && min(time.Until(proof.ValidUntil), time.Until(due.Add(-orgPrimaryMargin))) >= 18*time.Second {
			lookup, done := context.WithTimeout(ctx, time.Second)
			pending, err := orgKnownPendingParents(lookup, s, others)
			done()
			if err == nil && len(pending) >= 2 {
				pace := orgPace{start: now, due: due, headroom: expansion.OrgExpansionDecision, remainingTurns: orgMaxIdleTurns - stats.turns, priorTurns: stats.turns}
				group, handled, err := a.orgOverlapPendingHistory(context.WithValue(metered, orgOnlyPendingLane{}, true), s, w, pending, pace)
				if handled {
					stats.turns += group.turns
					stats.backlogTurns += group.backlogTurns
					stats.hydrationParents += group.hydrationParents
					stats.applied += group.applied
					stats.graphQL += group.graphQL
					stats.backing += group.backing
					stats.confirm += group.confirm
					stats.apply += group.apply
				}
				if err != nil {
					e = err
				}
			}
		}
	}
	_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "org_watch_expansion_cycle", "turns": stats.turns, "backlog_turns": stats.backlogTurns, "incremental_turns": stats.maintainedTurns, "wide_hydration_attempts": stats.widerTurns, "hydration_parent_arguments": stats.hydrationParents, "hydration_applied": stats.applied, "fixed_steps": stats.fixedSteps, "graphql_ms": stats.graphQL.Milliseconds(), "backing_ms": stats.backing.Milliseconds(), "final_confirmation_ms": stats.confirm.Milliseconds(), "native_apply_ms": stats.apply.Milliseconds(), "stop": stats.stop, "last_decision": stats.last, "elapsed_ms": time.Since(start).Milliseconds(), "quota": meter.Snapshot()})
	if e != nil {
		fmt.Fprintln(a.Stderr, `{"event":"org_watch_slice_deferred"}`)
	}
	// Code never owns a parallel writer and never earns history pacing credit.
	// Let the primary and its normal issue/PR wave run first. An error, a
	// protected reserve or the primary safety cutoff precludes starting code.
	w.historyActivity.Phase("file_or_models", stats.stop)
	if w.codeRoot != "" && primaryErr == nil && discoveryErr == nil && e == nil && stats.stop != "protected_reserve" && stats.stop != "primary_due" {
		a.orgCodeIdle(ctx, s, w, rows, due, func(fileEnd time.Time) {
			if stats.stop != "window" || stats.turns >= orgSlicesPerPoll || !w.sharedModelWorkers {
				return
			}
			add, err := a.pendingBeforeOptionalFiles(ctx, s, w, others, due, fileEnd, stats.turns)
			stats.turns += add.turns
			stats.applied += add.applied
			stats.hydrationParents += add.hydrationParents
			if err != nil && !a.localClosedSlotError(ctx, err) {
				e = errors.Join(e, err)
			}
		})
		if e == nil {
			a.orgPreparedIdle(ctx, s, w, rows, due)
		}
	}
	if !w.sharedModelWorkers && primaryErr == nil && discoveryErr == nil && !due.IsZero() {
		a.orgModelIdle(ctx, s, w, rows, due)
	}
	// Network model waits now overlap the existing source process. Give real
	// otherwise-idle time back to the same durable history rotation, without
	// resetting the primary deadline, total allowance or either provider reserve.
	w.historyActivity.Phase("between_history", "")
	if w.sharedModelWorkers && primaryErr == nil && discoveryErr == nil && e == nil && !due.IsZero() {
		used := stats.turns
		preferFixed := !deferFixed
		for used < orgMaxIdleTurns && time.Until(due.Add(-orgPrimaryMargin)) >= orgMinTurnWindow && ctx.Err() == nil {
			if w.expansionReady(ctx, s) != nil || expansion.OrgExpansionAtKnownFloor(time.Now()) {
				break
			}
			core, gql, ok, proof := expansion.OrgExpansionDecision(time.Now())
			strong := ok && core >= orgPlanningPoints && gql >= orgPlanningPoints && time.Until(proof.ValidUntil) >= orgMinTurnWindow
			budget := orgMaxIdleTurns - used
			if !strong {
				if used >= orgSlicesPerPoll {
					break
				}
				budget = 1
			}
			lookup, finish := context.WithTimeout(ctx, min(time.Second, time.Until(due.Add(-orgPrimaryMargin))))
			pending, payload, readErr := orgPendingSelections(lookup, s, others)
			finish()
			if readErr != nil || len(pending) == 0 {
				break
			}
			now := time.Now()
			extra := orgPace{start: now, due: due, headroom: expansion.OrgExpansionDecision, remainingTurns: budget, priorTurns: used}
			extraCtx, extraMeter := gh.WithOrgQuotaMeter(context.WithValue(ctx, orgOnlyPendingLane{}, true))
			var add orgPaceStats
			var err error
			paired := false
			reserved := false
			if !preferFixed && len(payload) > 0 {
				pending = payload
			}
			if preferFixed && !deferFixed && strong {
				add, err = a.closedCohortSlot(extraCtx, s, w, pending, extra, func(step context.Context, r gh.OrgRepository) error { return a.orgSelectedTurn(ctx, step, s, w, r) })
				reserved = add.turns > 0
			}
			localFailed := reserved && a.localClosedSlotError(ctx, err)
			if localFailed {
				deferFixed = true
				err = nil
			}
			preferFixed = !reserved && !deferFixed
			if !reserved && err == nil && strong && budget >= 2 && len(pending) >= 2 {
				add, paired, err = a.orgOverlapPendingHistory(extraCtx, s, w, pending, extra)
			}
			if !paired && !reserved && err == nil {
				add, err = extra.turns(extraCtx, s, "org_watch_last_id_v1:"+w.org, pending, func(step context.Context, r gh.OrgRepository) error { return a.orgSelectedTurn(ctx, step, s, w, r) })
			}
			w.historyActivity.Phase("between_history", add.stop)
			used += add.turns
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "org_watch_between_poll_history", "turns": add.turns, "hydration_applied": add.applied, "fixed_steps": add.fixedSteps, "parents": add.hydrationParents, "stop": add.stop, "authenticated_capacity": strong, "overlapped_repositories": paired, "graphql_ms": add.graphQL.Milliseconds(), "backing_ms": add.backing.Milliseconds(), "native_apply_ms": add.apply.Milliseconds(), "final_confirmation_ms": add.confirm.Milliseconds(), "elapsed_ms": time.Since(now).Milliseconds(), "quota": extraMeter.Snapshot()})
			if err != nil {
				e = errors.Join(e, err)
				break
			}
			if (add.applied == 0 && add.fixedSteps == 0 && (!localFailed || len(payload) == 0)) || add.turns == 0 || add.stop == "protected_reserve" || add.stop == "primary_due" {
				break
			}
			if !strong {
				if c, g, ok, receipt := expansion.OrgExpansionDecision(time.Now()); !ok || c < orgPlanningPoints || g < orgPlanningPoints || time.Until(receipt.ValidUntil) < orgMinTurnWindow {
					break
				}
			}
		}
	}
	return errors.Join(primaryErr, e, discoveryErr)
}

// The operational preflight deliberately has no store argument.
func (a *App) orgCensusReport(ctx context.Context, c *gh.Client, w *orgWatch) error {
	ctx = catalogContext(gh.WithOrgID(ctx, w.orgID), w)
	merged, members, installed, public, e := c.OrgCandidates(ctx, w.org)
	if e != nil {
		a.reportOrgCensusFailure(w, e)
		return &analyticsCommandError{cause: e}
	}
	w.catalogBudget.traversed = true
	grants := []orgGrant{}
	for _, r := range merged {
		m := "public_org"
		if members[r.ID] {
			m = "installation"
		}
		grants = append(grants, orgGrant{binding(r), "public", m})
	}
	return a.writeOutput("org_watch_census", map[string]any{"org_login": w.org, "org_id": strconv.FormatInt(w.orgID, 10), "selected_public": installed, "catalog_public": public, "catalog_quota": w.catalogBudget.summary(), "repositories": grants}, false)
}

type orgActorFenceKey struct{}

// Hold the publication lock only across SQLite persistence, never a network call.
func (w *orgWatch) actorGeneration() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.actorGenerationLocked()
}
func (w *orgWatch) actorGenerationLocked() string {
	expiry, err := time.Parse(time.RFC3339Nano, w.current.Expires)
	if w.publicationFailed || !w.current.Complete || err != nil || !time.Now().Before(expiry) {
		return ""
	}
	return w.current.Generation
}
func (w *orgWatch) actorCommit(ctx context.Context, generation string, save func(context.Context) error) error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	v := w.current
	expiry, e := time.Parse(time.RFC3339Nano, v.Expires)
	if w.publicationFailed || !v.Complete || generation == "" || generation != v.Generation || e != nil || !time.Now().Before(expiry) {
		return errors.New("organization actor grant expired or changed")
	}
	bound, cancel := context.WithDeadline(ctx, expiry)
	defer cancel()
	return save(bound)
}

// This is the writer's acceptance boundary: grant checks, all provider pages,
// backing checks, native writes and the final checkpoint must all succeed.
type orgEmptyDiscoveryKey struct{}
type orgFinishDiscoveryKey struct{}

func (a *App) orgSelectedTurn(ctx, step context.Context, s *store.Store, w *orgWatch, r gh.OrgRepository) error {
	step = context.WithValue(step, orgExpansionKindKey{}, orgOwnerHistory)
	err := w.runSelected(ctx, step, s, r, func(bound context.Context) error {
		if w.finite != nil && w.finite.hasReservation(r.ID) {
			return nil
		}
		note, _ := bound.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
		if note != nil && note.maintenanceDebt != nil {
			// Check the promoted obligation inside the ordinary expansion slot
			// before any other local cohort or released-parent work can run.
			if e := note.maintenanceDebt.check(bound, s, r); e != nil {
				if errors.Is(e, errMaintainedDebtChanged) {
					return nil
				}
				return e
			}
		} else {
			local, e := a.tryLocalCohortStep(bound, s, w.expansion, r)
			if e != nil || local {
				return e
			}
		}
		if window, ready := w.nativeModelWindow(); w.sharedModelWorkers && ready && time.Until(window.due.Add(-orgPrimaryMargin)) >= 12*time.Second {
			bound = w.expansion.WithOrgBackingPrefetch(bound)
		}
		return w.expansion.RunOrgContentTurn(bound, func(bound context.Context) error {
			emptyDiscovery := false
			if e := a.orgSlice(context.WithValue(bound, orgEmptyDiscoveryKey{}, &emptyDiscovery), s, w.expansion, r); e != nil {
				return e
			}
			if note, _ := bound.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt); note != nil && note.shortRefresh {
				return a.finishRecentOrgIncremental(bound, s, w, r, note)
			}
			// Finish a started, otherwise empty two-lane incremental within this
			// repository's current turn. All ordinary transport guards run again.
			end, bounded := bound.Deadline()
			if !emptyDiscovery || !bounded || time.Until(end) < 2*orgMinTurnWindow || w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
				return nil
			}
			raw, e := orgSchedulerState(bound, s, r)
			if e != nil {
				return e
			}
			var p orgSliceState
			if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r || p.Through == "" || p.Started == "" || p.Scanned != "" {
				return nil
			}
			if p.Lanes[0].Done == p.Lanes[1].Done || len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending)+p.Lanes[0].Owed+p.Lanes[1].Owed != 0 {
				return nil
			}
			return a.orgSlice(context.WithValue(bound, orgFinishDiscoveryKey{}, true), s, w.expansion, r)
		})
	})
	if err != nil {
		w.expansion.DiscardOrgContent()
	}
	return err
}

func (w *orgWatch) runSelected(ctx, step context.Context, s *store.Store, r gh.OrgRepository, run func(context.Context) error) error {
	return w.dispatchExpansion(step, s, func() error {
		if !w.allowActor(r.NodeID, r.FullName) {
			return errors.New("organization grant expired")
		}
		w.mu.RLock()
		expiry, _ := time.Parse(time.RFC3339Nano, w.current.Expires)
		w.mu.RUnlock()
		bound, cancel := context.WithDeadline(step, expiry)
		defer cancel()
		e := run(gh.WithOrgRepository(bound, r))
		if e != nil && gh.IsOrgIdentityError(e) {
			return errors.Join(e, w.revoke(ctx, s, r, e))
		}
		return e
	})
}

func orgNotBefore(ctx context.Context, s *store.Store, key string) (time.Time, error) {
	raw, e := s.AnalyticsState(ctx, key)
	if e != nil || raw == "" {
		return time.Time{}, e
	}
	return time.Parse(time.RFC3339Nano, raw)
}

var errOrgCooldown = errors.New("organization expansion waiting for quota")
var errOrgCooldownStorage = errors.New("organization expansion quota state unavailable")

// The expansion key is shared going forward. Always honor a longer deadline
// written by the previously independent actor lane, including after upgrade.
func (w *orgWatch) expansionDeadline(ctx context.Context, s *store.Store) (time.Time, error) {
	until, err := orgNotBefore(ctx, s, "org_watch_expansion_not_before_v1:"+w.org)
	if err != nil {
		return time.Time{}, err
	}
	actors, err := orgNotBefore(ctx, s, "org_watch_actors_not_before_v1:"+w.org)
	if actors.After(until) {
		until = actors
	}
	return until, err
}

func (w *orgWatch) expansionReady(ctx context.Context, s *store.Store) error {
	until, err := w.expansionDeadline(ctx, s)
	if err != nil {
		return errors.Join(errOrgCooldownStorage, err)
	}
	if time.Now().Before(until) {
		return errOrgCooldown
	}
	return nil
}

// Flagship requests never take the expansion slot. Only publication of an
// actual provider throttle joins that queue. Announce the deadline first so
// an actor already queued ahead of this publisher cannot dispatch past it.
func (w *orgWatch) notePrimaryThrottle(cause error) bool {
	now := time.Now()
	at := gh.OrgProviderRetryAt(cause, now)
	if !at.After(now) {
		return false
	}
	w.noteExpansionDeadline(at)
	return true
}

// Wait for the slot only after any required public-grant withdrawal.
func (w *orgWatch) flushPrimaryThrottle(ctx context.Context, s *store.Store, cause error) error {
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), orgSliceBudget+5*time.Second)
	defer cancel()
	if err := w.withExpansionSlot(context.WithValue(save, orgExpansionKindKey{}, orgOwnerCooldown), func() error { return w.persistExpansionDeadline(save, s) }); err != nil {
		return errors.Join(cause, errOrgCooldownStorage, err)
	}
	return cause
}

func (w *orgWatch) noteExpansionDeadline(at time.Time) {
	w.retryMu.Lock()
	defer w.retryMu.Unlock()
	if at.After(w.pendingRetry) {
		w.pendingRetry = at
	}
}

func (w *orgWatch) withExpansionSlot(ctx context.Context, run func() error) error {
	w.expansionOnce.Do(func() { w.expansionSlot = make(chan struct{}, 1) })
	if ctx.Value(finiteTrySlot{}) == true {
		select {
		case w.expansionSlot <- struct{}{}:
		default:
			return errFiniteSlotBusy
		}
	} else {
		select {
		case w.expansionSlot <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	kind, _ := ctx.Value(orgExpansionKindKey{}).(orgOwnerKind)
	w.expansionOwner.Store(uint32(kind))
	defer func() { w.expansionOwner.Store(0); <-w.expansionSlot }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return run()
}

// Each history slice and actor call (including healthy-peer retries) checks
// the shared floor before sending any probe or content, and publishes any
// throttle before releasing admission to the next worker.
func (w *orgWatch) dispatchExpansion(ctx context.Context, s *store.Store, send func() error) error {
	return w.withExpansionSlot(ctx, func() error {
		if err := w.persistExpansionDeadline(ctx, s); err != nil {
			return err
		}
		if err := w.expansionReady(ctx, s); err != nil {
			return err
		}
		err := send()
		now := time.Now()
		if at := gh.OrgRetryAt(err, now); at.After(now) {
			w.noteExpansionDeadline(at)
			// A slice may expire while receiving the response. Use an
			// independent, bounded context only for saving its receipt.
			save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if e := w.persistExpansionDeadline(save, s); e != nil {
				return errors.Join(err, e)
			}
			return errors.Join(errOrgCooldown, err)
		}
		return err
	})
}

func (w *orgWatch) persistExpansionDeadline(ctx context.Context, s *store.Store) error {
	w.retryMu.Lock()
	defer w.retryMu.Unlock()
	if w.pendingRetry.IsZero() {
		return nil
	}
	err := s.WithTx(ctx, func(tx *store.Store) error {
		key := "org_watch_expansion_not_before_v1:" + w.org
		current, err := orgNotBefore(ctx, tx, key)
		if err != nil {
			return err
		}
		legacy, err := orgNotBefore(ctx, tx, "org_watch_actors_not_before_v1:"+w.org)
		if err != nil {
			return err
		}
		at := w.pendingRetry
		if legacy.After(at) {
			at = legacy
		}
		if !at.After(current) {
			return nil
		}
		return tx.SetAnalyticsState(ctx, key, at.UTC().Format(time.RFC3339Nano))
	})
	if err != nil {
		return errors.Join(errOrgCooldownStorage, err)
	}
	w.pendingRetry = time.Time{}
	return nil
}

// A later opportunity uses already discovered, durable numbers. Never spend
// another request on a completed or merely cataloged repository in this poll.
func orgKnownPendingParents(ctx context.Context, s *store.Store, rows []gh.OrgRepository) ([]gh.OrgRepository, error) {
	all, _, e := orgPendingSelections(ctx, s, rows)
	return all, e
}
func orgPendingSelections(ctx context.Context, s *store.Store, rows []gh.OrgRepository) ([]gh.OrgRepository, []gh.OrgRepository, error) {
	var payload []gh.OrgRepository
	out := make([]gh.OrgRepository, 0, len(rows))
	for _, r := range rows {
		raw, e := orgSchedulerState(ctx, s, r)
		if e != nil {
			return nil, nil, e
		}
		if raw == "" {
			continue
		}
		var p orgSliceState
		if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r {
			return nil, nil, errors.New("pending history owner mismatch")
		}
		if p.hasFixedPreparation() || p.hasClosedCompletion() && len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) == 0 {
			out = append(out, r)
		} else if len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) > 0 {
			out = append(out, r)
			payload = append(payload, r)
		}
	}
	return out, payload, nil
}
