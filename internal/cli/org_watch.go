package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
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

// Ceiling for fast turns, not a quota to spend. Each distinct non-primary
// repository gets at most one turn inside the shared deadline.
const orgSlicesPerPoll = 16

type orgWatch struct {
	catalogBudget     *orgCatalogBudget // belongs to one read-only preflight or one-shot grant
	org, primary      string
	orgID             int64
	installed         map[int64]bool
	expansion         *gh.Client // shared by expansion history and actor workers
	mu                sync.RWMutex
	current           orgPublicSnapshot
	fence             *orgReleaseFence
	pinEstablished    bool
	archiveIdentity   string
	publicationFailed bool
	expansionMu       sync.Mutex // serialize both lanes through admission, provider response, and cooldown publication
	pendingRetry      time.Time  // retain an unpersisted deadline on a storage failure
}

func (w *orgWatch) set(v orgPublicSnapshot) { w.mu.Lock(); defer w.mu.Unlock(); w.current = v }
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
	defer func() { w.publicationFailed = err != nil }()
	if w.fence == nil {
		return errors.New("public grant publication requires archive dispatch fence")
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
	var expired bool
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
	if expired {
		return errors.New("organization inventory expired before fenced publication")
	}
	return nil
}
func (w *orgWatch) revoke(ctx context.Context, s *store.Store, r gh.OrgRepository) error {
	w.mu.RLock()
	v := w.current
	v.Repositories = []orgGrant{}
	for _, b := range w.current.Repositories {
		if b.orgBinding != binding(r) {
			v.Repositories = append(v.Repositories, b)
		}
	}
	w.mu.RUnlock()
	return w.storeSnapshot(ctx, s, v)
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

// Reserve the next turn before any provider work. Even a killed process or a
// repository that always fails cannot monopolize the first turn on restart.
func orgTurns(ctx context.Context, s *store.Store, key string, rows []gh.OrgRepository, run func(context.Context, gh.OrgRepository) error) error {
	if len(rows) == 0 {
		return nil
	}
	raw, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return e
	}
	var last int64
	if raw != "" {
		last, e = strconv.ParseInt(raw, 10, 64)
		if e != nil || last < 1 {
			return errors.New("invalid org scheduler checkpoint")
		}
	}
	start := sort.Search(len(rows), func(i int) bool { return rows[i].ID > last })
	window, cancel := context.WithTimeout(ctx, orgSliceBudget)
	defer cancel()
	var failures []error
	for i := 0; i < len(rows) && i < orgSlicesPerPoll && window.Err() == nil; i++ {
		r := rows[(start+i)%len(rows)]
		if e = s.SetAnalyticsState(window, key, strconv.FormatInt(r.ID, 10)); e != nil {
			return errors.Join(append(failures, e)...)
		}
		if e = run(window, r); e != nil {
			failures = append(failures, e)
			var limited *gh.RateLimitReserveError
			if errors.Is(e, errOrgCooldown) || errors.Is(e, errOrgCooldownStorage) || errors.As(e, &limited) || gh.IsRateLimited(e) || !gh.OrgRetryAt(e, time.Now()).IsZero() {
				break
			}
		}
	}
	return errors.Join(failures...)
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
	ctx = gh.WithOrgID(ctx, w.orgID)
	at := time.Now()
	var rows []gh.OrgRepository
	var discoveryErr, e error
	w.mu.RLock()
	cached := w.current
	if w.publicationFailed {
		cached.Complete = false
	}
	w.mu.RUnlock()
	observed, te := time.Parse(time.RFC3339Nano, cached.Observed)
	if cached.Complete && te == nil && time.Since(observed) >= 0 && time.Since(observed) < 3*time.Minute {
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
			return e
		}
		if at.Before(until) {
			discoveryErr = errors.New("organization census rate-limit wait")
		} else {
			candidates, member, _, _, discoveryErr = c.OrgCandidates(ctx, w.org)
			if retry := gh.OrgRetryAt(discoveryErr, time.Now()); retry.After(time.Now()) {
				if e = s.SetAnalyticsState(ctx, key, retry.UTC().Format(time.RFC3339Nano)); e != nil {
					return e
				}
			}
		}
		if discoveryErr == nil && time.Since(at) < orgFreshness {
			w.installed = member
			rows, e = w.reconcile(ctx, s, candidates, at)
			if e != nil {
				return e
			}
		} else {
			fmt.Fprintln(a.Stderr, `{"event":"org_watch_discovery_deferred"}`)
			if e = w.storeSnapshot(ctx, s, orgPublicSnapshot{Complete: false, Observed: at.UTC().Format(time.RFC3339Nano), Expires: at.UTC().Format(time.RFC3339Nano), Repositories: []orgGrant{}}); e != nil {
				return e
			}
		}
	}
	pinned, err := retainedPrimary(ctx, s, w.primary)
	if err == nil {
		err = c.ConfirmOrgPrimary(ctx, pinned)
	}
	var primary gh.OrgRepository
	others := make([]gh.OrgRepository, 0, len(rows))
	for _, r := range rows {
		if r.FullName == w.primary {
			primary = r
		} else {
			others = append(others, r)
		}
	}
	var primaryErr error
	if len(rows) == 0 && discoveryErr != nil && err == nil {
		primary = pinned
	}
	if primary.ID == 0 {
		primaryErr = errors.New("primary repository lacks verified public identity")
	} else if err != nil || primary != pinned {
		primaryErr = errors.Join(errors.New("primary confirmation failed"), err, w.revoke(ctx, s, primary))
	} else {
		primaryErr, err = a.orgPrimaryCycle(ctx, s, c, w, primary, owner, repo)
	}
	// The existing handoff consumers interpret this event as the primary receipt.
	// Never emit it for an expansion slice or while the primary is unconfirmed.
	if gh.IsOrgIdentityError(primaryErr) && err == nil {
		primaryErr = errors.Join(primaryErr, w.revoke(ctx, s, primary))
	}
	a.analyticsUpdateLog(primaryErr)
	var limited *gh.RateLimitReserveError
	if errors.As(primaryErr, &limited) || gh.IsRateLimited(primaryErr) {
		return primaryErr
	}
	if e := w.expansionReady(ctx, s); e != nil {
		return errors.Join(primaryErr, discoveryErr, e)
	}
	if w.expansion == nil {
		w.expansion = c.OrgExpansionClient()
	}
	expansion := w.expansion
	e = orgTurns(ctx, s, "org_watch_last_id_v1:"+w.org, others, func(step context.Context, r gh.OrgRepository) error {
		return w.runSelected(ctx, step, s, r, func(bound context.Context) error { return a.orgSlice(bound, s, expansion, r) })
	})
	if e != nil {
		fmt.Fprintln(a.Stderr, `{"event":"org_watch_slice_deferred"}`)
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
			return errors.Join(e, w.revoke(ctx, s, r))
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

// Only expansion operations take this lock; neither flagship polling nor
// census/visibility publication waits for an actor request. A history slice
// returns on its first throttle. Each actor call (including healthy-peer
// retries) must pass here individually. Holding through publication prevents
// a worker queued before a rejection from sending a quota probe or content.
func (w *orgWatch) dispatchExpansion(ctx context.Context, s *store.Store, send func() error) error {
	w.expansionMu.Lock()
	defer w.expansionMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.pendingRetry.IsZero() {
		if err := w.persistExpansionDeadline(ctx, s); err != nil {
			return err
		}
	}
	if err := w.expansionReady(ctx, s); err != nil {
		return err
	}
	err := send()
	now := time.Now()
	if at := gh.OrgRetryAt(err, now); at.After(now) {
		w.pendingRetry = at
		// A 25-second slice (or shutdown) may expire while receiving the
		// response. Use a separate bounded context only for saving its receipt.
		save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if e := w.persistExpansionDeadline(save, s); e != nil {
			return errors.Join(err, e)
		}
		return errors.Join(errOrgCooldown, err)
	}
	return err
}

func (w *orgWatch) persistExpansionDeadline(ctx context.Context, s *store.Store) error {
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
