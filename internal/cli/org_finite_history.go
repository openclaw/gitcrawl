package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const finiteFormat = "gitcrawl.finite-history.v1"

var errFiniteReservationChanged = errors.New("finite source reservation or public binding changed")

type finiteDescriptor struct {
	Format, ArchiveIdentity, Org, Epoch string
	OrgID, Generation                   int64
	Repositories                        []gh.OrgRepository
}
type finiteHistory struct {
	largestID   int64
	readyDemand atomic.Int32
	extraAfter  atomic.Int64
	primaryTurn atomic.Uint64
	readyOnce   sync.Once
	readySlot   chan struct{}
	nextPrimary atomic.Int64
	primary     sync.RWMutex
	desc        finiteDescriptor
	key         string
	provider    *gh.OrgFiniteProvider
	busy        sync.Map         // stable provider ID -> its one reserved in-flight plan
	epochs      map[int64]uint64 // protected by the orgWatch grant mutex
	next        map[int64]time.Time
	lastFair    int64
	turn        int
}
type finitePick struct {
	widerPullRequests bool
	owedAtSelection   int
	page              bool
	retry, attempts   int
	repo              gh.OrgRepository
	lane, remaining   int
	checkpoint        string
}
type finiteLeaseKey struct{}
type finiteLease struct {
	acquireUntil time.Time
	retryMu      sync.Mutex
	shadow       string
	fetched      int
	watch        *orgWatch
	epoch        uint64
	checkpoint   string
	state        orgSliceState
	lane         int
	numbers      []int
	attempt      *orgHistoryAttempt
}

func readFiniteHistory(ctx context.Context, s *store.Store, w *orgWatch) (*finiteHistory, error) {
	p := filepath.Join(filepath.Dir(s.Path()), "org-history-backfill.json")
	info, e := os.Lstat(p)
	if os.IsNotExist(e) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	if !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return nil, errors.New("invalid finite source cohort file")
	}
	raw, e := os.ReadFile(p)
	if e != nil {
		return nil, e
	}
	var v finiteDescriptor
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if e = d.Decode(&v); e != nil {
		return nil, e
	}
	if e = d.Decode(&struct{}{}); e != io.EOF {
		return nil, errors.New("trailing finite source data")
	}
	if v.Format != finiteFormat || v.ArchiveIdentity != w.archiveIdentity || v.Org != w.org || v.OrgID != w.orgID || len(v.Repositories) < 1 || len(v.Repositories) > 98 {
		return nil, errors.New("finite source cohort binding differs")
	}
	var epoch string
	var generation int64
	if e = s.DB().QueryRowContext(ctx, "select epoch,generation from change_contract_state where id=1").Scan(&epoch, &generation); e != nil {
		return nil, e
	}
	if v.Epoch != epoch || v.Generation != generation {
		return nil, errors.New("finite source journal changed")
	}
	ids := map[int64]bool{}
	names := map[string]bool{}
	nodes := map[string]bool{}
	for _, r := range v.Repositories {
		owner, _, e := parseOwnerRepo(r.FullName)
		if e != nil || owner != w.org || r.FullName == w.primary || r.ID < 1 || r.NodeID == "" || ids[r.ID] || names[r.FullName] || nodes[r.NodeID] {
			return nil, errors.New("unbound or duplicate finite repository")
		}
		ids[r.ID] = true
		names[r.FullName] = true
		nodes[r.NodeID] = true
	}
	sum := sha256.Sum256(raw)
	key := fmt.Sprintf("org_finite_history_v1:%x", sum)
	done, e := s.AnalyticsState(ctx, key+":complete")
	if e != nil || done != "" {
		return nil, e
	}
	return &finiteHistory{desc: v, key: key, next: map[int64]time.Time{}}, nil
}
func (f *finiteHistory) candidates(ctx context.Context, s *store.Store, w *orgWatch) ([]finitePick, bool, error) {
	now := time.Now()
	list := []finitePick{}
	var largestID int64
	largestGap := 0
	complete := 0
	for _, r := range f.desc.Repositories {
		donekey := f.key + ":done:" + strconv.FormatInt(r.ID, 10)
		done, e := s.AnalyticsState(ctx, donekey)
		if e != nil {
			return nil, false, e
		}
		if done != "" {
			complete++
			continue
		}
		if !w.allowActor(r.NodeID, r.FullName) {
			continue
		}
		raw, e := orgSchedulerState(ctx, s, r)
		if e != nil {
			return nil, false, e
		}
		var p orgSliceState
		if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r || p.Generation == "" {
			continue
		}
		remaining := 0
		if p.Through == "" {
			for _, l := range p.Lanes {
				remaining += max(0, l.Total-l.Members)
			}
			if remaining > largestGap || remaining == largestGap && remaining > 0 && r.ID < largestID {
				largestID = r.ID
				largestGap = remaining
			}
		}
		if now.Before(f.next[r.ID]) {
			continue
		}
		if p.Through != "" {
			gen := w.actorGeneration()
			positive := false
			if gen != "" {
				e = f.writer(ctx, func(child context.Context) error {
					return w.actorCommit(child, gen, func(bound context.Context) error {
						if !finiteMember(w.current, r) {
							return errFiniteReservationChanged
						}
						return s.WithTx(bound, func(tx *store.Store) error {
							positive = false
							current, e := orgSchedulerState(bound, tx, r)
							if e != nil || current != raw {
								return e
							}
							checked, e := tx.ConfirmedOrgHistoryThrough(bound, r.FullName, p.Through)
							if e != nil || !checked {
								return e
							}
							first, e := tx.NeedsFirstOrgIncremental(bound, r.FullName, r.ID, r.NodeID, p.Generation, p.Through)
							if e != nil || first {
								return e
							}
							proof, _ := json.Marshal(map[string]any{"repository": r, "generation": p.Generation, "verified_through": p.Through, "checked_at": now.UTC().Format(time.RFC3339Nano)})
							e = tx.SetAnalyticsState(bound, donekey, string(proof))
							positive = e == nil
							return e
						})
					})
				})
				if errors.Is(e, errFiniteSlotBusy) {
					continue
				}
				if e != nil {
					return nil, false, e
				}
			}
			if positive {
				complete++
			}
			continue
		}
		if p.Next < 0 || p.Next > 1 {
			continue
		}
		if p.Fixed != nil && (p.Fixed.validate(p) != nil || p.Fixed.Phase != "hydrate" && p.Fixed.Phase != "catchup") {
			continue
		}
		for k := 0; k < 2; k++ {
			i := (p.Next + k) % 2
			l := p.Lanes[i]
			_, scanReady := p.finiteScanWindow(now)
			payload := scanReady && !l.Done && len(l.Pending) > 0 && len(l.Pending) <= 100
			page := p.finitePageEligible(i, now)
			retry, attempts := 0, 0
			// A drained but resumable lane has real fresh work. Honor its
			// persisted fresh/repair turn just as the ordinary source does.
			if l.Owed > 0 && (l.RetryTurn || !payload && !page) {
				retry, attempts, e = orgDueNamedDebt(ctx, s, p.debtPrefix(i), now)
				if e != nil {
					return nil, false, e
				}
			}
			if retry != 0 || payload || page {
				list = append(list, finitePick{repo: r, lane: i, remaining: remaining, checkpoint: raw, retry: retry, attempts: attempts, page: retry == 0 && page, owedAtSelection: l.Owed})
				break
			}
		}
	}
	f.largestID = largestID
	return list, complete == len(f.desc.Repositories), nil
}
func finiteLargestWork(list []finitePick) finitePick {
	sort.Slice(list, func(i, j int) bool {
		if list[i].remaining != list[j].remaining {
			return list[i].remaining > list[j].remaining
		}
		return list[i].repo.ID < list[j].repo.ID
	})
	return list[0]
}

func (f *finiteHistory) extraWriterReady(s *store.Store, total int) bool {
	_, _, ok := f.extraWriterRoom(s, total, time.Now())
	return ok
}

func (f *finiteHistory) extraWriterRoom(s *store.Store, total int, now time.Time) (time.Duration, int32, bool) {
	ready := f.readyDemand.Load()
	if total < 3 || total > 4 || now.UnixNano() < f.extraAfter.Load() || ready > 1 {
		return 0, ready, false
	}
	end, ok := f.writerWindow(now)
	room := end.Sub(now)
	if !ok || room < orgHydrationStartWindow {
		return room, ready, false
	}
	stats := s.DB().Stats()
	if stats.MaxOpenConnections > 0 && stats.InUse >= stats.MaxOpenConnections {
		return room, ready, false
	}
	if !f.primary.TryRLock() {
		return room, ready, false
	}
	f.primary.RUnlock()
	return room, ready, true
}

// Keep the largest enrolled unfinished frontier in flight whenever it has
// actual work and its own backoff permits it. Other base opportunities retain
// their original rotation; additional seats serve the largest eligible peer.
func (f *finiteHistory) selectAvailable(eligible []finitePick, extra bool) (finitePick, bool) {
	for _, v := range eligible {
		if v.repo.ID == f.largestID {
			return v, true
		}
	}
	if extra {
		return finiteLargestWork(eligible), false
	}
	pick := f.choose(eligible)
	if f.turn%3 == 2 {
		f.lastFair = pick.repo.ID
	}
	f.turn++
	return pick, false
}

func (f *finiteHistory) choose(list []finitePick) finitePick {
	if f.turn%3 == 0 {
		return finiteLargestWork(list)
	}
	if f.turn%3 == 1 {
		sort.Slice(list, func(i, j int) bool {
			if list[i].remaining != list[j].remaining {
				return list[i].remaining < list[j].remaining
			}
			return list[i].repo.ID < list[j].repo.ID
		})
		return list[0]
	}
	sort.Slice(list, func(i, j int) bool { return list[i].repo.ID < list[j].repo.ID })
	i := sort.Search(len(list), func(i int) bool { return list[i].repo.ID > f.lastFair })
	return list[i%len(list)]
}

// If every available seat could select a different repository, preserve its
// ordinary allowance. A large fresh PR frontier can use more of one native
// 25-alias query when there is no distinct work for at least one seat.
func (p finitePick) canWidenPullRequests(largest bool, eligible, available int) bool {
	return largest && p.lane == 1 && !p.page && p.retry == 0 && p.remaining > 16 && eligible > 0 && eligible < available
}

type finitePhaseKey struct{}
type finitePhase struct {
	PriceWaitMS                                                           int64
	PriceWaits                                                            int
	offer                                                                 *gh.OrgFinitePreparationOffer
	LargestPriority                                                       bool
	Extra                                                                 bool
	ActiveAtSelection                                                     int
	WriterAdmissionWaitMS                                                 int64
	ListPhase                                                             string
	ListElapsedMS                                                         int64
	ReadyAt                                                               time.Time
	SettlementMS, WriterQueueMS                                           int64
	Confirmations                                                         int
	SettledAfterAcquisition                                               bool
	BackingDetails, BackingPages, BackingQuota                            int
	ListRequests, ListRecords, ListCandidates, ListAdopted, CachedAdopted int
	Prefetched, Adopted                                                   int
	RetriedReads                                                          int
	PageStaged                                                            bool
	Queued                                                                int
	Epoch                                                                 uint64
	Bound                                                                 bool
	Stage                                                                 string
	Reserved                                                              int
}
type finiteClientSlot struct {
	client *gh.Client
	extra  bool
}
type finiteResult struct {
	phase  finitePhase
	pick   finitePick
	client *gh.Client
	count  int
	err    error
	began  time.Time
}

func onlyExtraClients(slots []finiteClientSlot) bool {
	for _, s := range slots {
		if !s.extra {
			return false
		}
	}
	return true
}

func (a *App) runFiniteHistory(ctx context.Context, s *store.Store, w *orgWatch, source *gh.Client) {
	f := w.finite
	owner, stop := context.WithCancel(gh.WithOrgHistoryActivity(gh.WithOrgID(ctx, w.orgID), w.historyActivity))
	var workers sync.WaitGroup

	tick := time.NewTicker(350 * time.Millisecond)
	defer tick.Stop()
	var lastClaimObservation time.Time
	var pos struct {
		Turn int
		Fair int64
	}
	cursor, _ := s.AnalyticsState(ctx, f.key+":cursor")
	if json.Unmarshal([]byte(cursor), &pos) == nil {
		f.turn = pos.Turn
		f.lastFair = pos.Fair
	}
	clients := []finiteClientSlot{{source.OrgExpansionClient(), false}, {source.OrgExpansionClient(), false}, {source.OrgExpansionClient(), true}, {source.OrgExpansionClient(), true}}
	results := make(chan finiteResult, len(clients))
	active := map[int64]bool{}
	defer func() {
		stop()
		workers.Wait()
		close(results)
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Second)
		defer cancel()
		for r := range results {
			a.recordFiniteResult(cleanup, s, w, r)
		}
	}()
	for {
		select {
		case <-owner.Done():
			return
		case r := <-results:
			delete(active, r.pick.repo.ID)
			clients = append(clients, finiteClientSlot{r.client, r.phase.Extra})
			a.recordFiniteResult(owner, s, w, r)
		case <-tick.C:
			f.provider.PruneExpiredBackingPages(time.Now())
			if len(clients) == 0 || w.actorGeneration() == "" || w.expansionReady(owner, s) != nil {
				continue
			}
			if onlyExtraClients(clients) && (!f.extraWriterReady(s, len(active)+1) || !f.provider.AdditionalFinitePreparation(len(active)+1, time.Now())) {
				continue
			}
			list, done, e := f.candidates(owner, s, w)
			if e != nil {
				continue
			}
			if done && len(active) == 0 {
				if f.writer(owner, func(bound context.Context) error {
					return s.SetAnalyticsState(bound, f.key+":complete", time.Now().UTC().Format(time.RFC3339Nano))
				}) == nil {
					f.provider.Retire()
					return
				}
				continue
			}
			// Fill both available base seats before collecting a fast priority
			// result. It cannot reclaim every tick while its sibling stays idle.
			for len(clients) > 0 {
				slotIndex := 0
				for i, slot := range clients {
					if !slot.extra {
						slotIndex = i
						break
					}
				}
				slot := clients[slotIndex]
				eligible := make([]finitePick, 0, len(list))
				for _, v := range list {
					if !active[v.repo.ID] {
						eligible = append(eligible, v)
					}
				}
				if len(eligible) == 0 {
					// Only sample a real no-choice branch. Observing it neither
					// starts work nor reserves another wire, writer or source row.
					now := time.Now()
					if now.Sub(lastClaimObservation) >= time.Second {
						lastClaimObservation = now
						a.observeIdleFiniteClaim(owner, s, w, list, active, slot.extra, now)
					}
					break
				}
				var offer *gh.OrgFinitePreparationOffer
				if slot.extra {
					// Candidate discovery can wait on the native database. Re-price the
					// actual active set after selection and again inside reservation.
					if !f.extraWriterReady(s, len(active)+1) {
						break
					}
					offer = f.provider.OfferAdditionalFinitePreparation(len(active)+1, time.Now())
					if offer == nil {
						break
					}
				}
				selected, priority := f.selectAvailable(eligible, slot.extra)
				if selected.canWidenPullRequests(priority, len(eligible), len(clients)) {
					// Prove that one more actual preparation fits after assigning
					// every distinct eligible candidate, including optional slots.
					total := max(3, len(active)+len(eligible)+1)
					if f.extraWriterReady(s, total) {
						_, selected.widerPullRequests = f.provider.AdditionalFiniteCapacity(total, time.Now())
					}
				}
				clients = append(clients[:slotIndex], clients[slotIndex+1:]...)
				active[selected.repo.ID] = true
				workers.Add(1)
				go func(pick finitePick, slot finiteClientSlot, activeCount int, offer *gh.OrgFinitePreparationOffer, priority bool) {
					client := slot.client
					defer workers.Done()
					began := time.Now()
					step, cancel := context.WithCancel(owner)
					phase := finitePhase{Stage: "selection", Extra: slot.extra, ActiveAtSelection: activeCount, offer: offer, LargestPriority: priority}
					step = context.WithValue(step, finitePhaseKey{}, &phase)
					count, e := a.finiteTurn(step, s, w, client, pick)
					cancel()
					out := finiteResult{pick: pick, client: client, count: count, err: e, began: began, phase: phase}
					// Persist provider stops and this worker's original-epoch denial
					// immediately, including while the owner is shutting down.
					if e != nil {
						out.err = errors.Join(e, w.finishFiniteFailure(owner, s, out))
					}
					results <- out
				}(selected, slot, len(active), offer, priority)
			}
		}
	}
}
func (a *App) recordFiniteResult(ctx context.Context, s *store.Store, w *orgWatch, r finiteResult) {
	f := w.finite
	picked, count, e, began := r.pick, r.count, r.err, r.began
	if count > 0 || r.phase.PageStaged {
		b, _ := json.Marshal(struct {
			Turn int
			Fair int64
		}{f.turn, f.lastFair})
		_ = f.writer(ctx, func(bound context.Context) error { return s.SetAnalyticsState(bound, f.key+":cursor", string(b)) })
	}
	reason := finiteOutcome(e, time.Now())
	if e != nil {
		delay := 8 * time.Second
		if reason == "source_slot_busy" {
			delay = time.Second
		}
		if optionalSeatDeferral(r, reason) {
			// The shared window changed before any repository work. Keep the
			// extra planner quiet without deferring this repo's base rotation.
			f.extraAfter.Store(time.Now().Add(time.Second).UnixNano())
		} else {
			f.next[picked.repo.ID] = time.Now().Add(delay)
		}
	}
	if e != nil || count > 0 || r.phase.PageStaged {
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_finite_history", "at": time.Now().UTC(), "repository_id": picked.repo.ID, "lane": picked.lane, "remaining_at_selection": picked.remaining, "wider_pull_request_opportunity": picked.widerPullRequests, "lane_debt_at_selection": picked.owedAtSelection, "phase": r.phase.Stage, "reserved": r.phase.Reserved, "additional_preparation": r.phase.Extra, "largest_frontier_priority": r.phase.LargestPriority, "active_preparations_at_selection": r.phase.ActiveAtSelection, "running_finite_headroom": f.provider.FiniteCapacity(time.Now()), "page_staged": r.phase.PageStaged, "numbers_queued": r.phase.Queued, "preempted_read_retries": r.phase.RetriedReads, "backing_prefetch_attempted": r.phase.Prefetched, "backing_prefetch_adopted": r.phase.Adopted, "backing_issue_list_requests": r.phase.ListRequests, "backing_issue_list_records": r.phase.ListRecords, "backing_issue_list_candidates": r.phase.ListCandidates, "backing_issues_from_pages": r.phase.ListAdopted, "backing_issues_from_cached_pages": r.phase.CachedAdopted, "backing_detail_http": r.phase.BackingDetails, "backing_list_http": r.phase.BackingPages, "acquisition_core_quota_http": r.phase.BackingQuota, "settlement_ms": r.phase.SettlementMS, "backing_list_phase": r.phase.ListPhase, "backing_list_elapsed_ms": r.phase.ListElapsedMS, "queued_writer_ms": r.phase.WriterQueueMS, "pending_price_waits": r.phase.PriceWaits, "pending_price_wait_ms": r.phase.PriceWaitMS, "writer_admission_wait_ms": r.phase.WriterAdmissionWaitMS, "settlement_confirmations": r.phase.Confirmations, "settled_after_acquisition_window": r.phase.SettledAfterAcquisition, "retry_number": picked.retry, "parents_applied": count, "elapsed_ms": time.Since(began).Milliseconds(), "outcome": reason, "provider": f.provider.Metrics()})
	}
}
func optionalSeatDeferral(r finiteResult, reason string) bool {
	if !r.phase.Extra || r.phase.Reserved != 0 || r.phase.PageStaged || !onlyLocalFiniteAdmission(r.err) {
		return false
	}
	switch reason {
	case "extra_capacity_deferred", "source_slot_busy", "shared_provider_yield", "source_preempted":
		return true
	}
	return false
}

func finiteOutcome(err error, now time.Time) string {
	switch {
	case err == nil:
		return "completed"
	case gh.IsOrgIdentityError(err):
		return "source_identity_denied"
	case gh.OrgRetryAt(err, now).After(now):
		return "provider_cooldown"
	case errors.Is(err, gh.ErrFiniteExtraDeferred) && onlyLocalFiniteAdmission(err):
		return "extra_capacity_deferred"
	case errors.Is(err, gh.ErrFiniteProviderUnavailable) && onlyLocalFiniteAdmission(err):
		return "shared_provider_yield"
	case errors.Is(err, gh.ErrFiniteProviderYield) && onlyLocalFiniteAdmission(err):
		return "source_preempted"
	case errors.Is(err, errFiniteSlotBusy):
		return "source_slot_busy"
	case errors.Is(err, errFiniteReservationChanged), errors.Is(err, gh.ErrFiniteHistoryVersionChanged):
		return "source_changed"
	default:
		return "source_deferred"
	}
}

func (a *App) finiteTurn(ctx context.Context, s *store.Store, w *orgWatch, c *gh.Client, pick finitePick) (int, error) {
	return a.finiteTurnBefore(ctx, s, w, c, pick, time.Now().Add(45*time.Second))
}
func (a *App) finiteTurnBefore(ctx context.Context, s *store.Store, w *orgWatch, c *gh.Client, pick finitePick, acquireUntil time.Time) (int, error) {
	f := w.finite
	w.expansionOnce.Do(func() { w.expansionSlot = make(chan struct{}, 1) })

	r := pick.repo
	epoch, positive := w.finiteEpoch(r)
	if !positive {
		return 0, errFiniteReservationChanged
	}
	phase, _ := ctx.Value(finitePhaseKey{}).(*finitePhase)
	if phase == nil {
		phase = &finitePhase{}
		ctx = context.WithValue(ctx, finitePhaseKey{}, phase)
	}
	phase.Epoch, phase.Bound = epoch, true
	ctx = gh.WithOrgRepository(ctx, r)
	ctx = context.WithValue(ctx, finiteWithdrawalKey{}, finiteWithdrawal{r, epoch})
	allowed := func() bool {
		if current, ok := w.finiteEpoch(r); !ok || current != epoch {
			return false
		}
		w.retryMu.Lock()
		defer w.retryMu.Unlock()
		return !time.Now().Before(w.pendingRetry)
	}
	if !allowed() {
		return 0, errFiniteReservationChanged
	}
	phase.Stage = "provider_admission"
	proposal, stopProposal := context.WithDeadline(ctx, acquireUntil)
	defer stopProposal()
	var pc context.Context
	var ready bool
	if phase.Extra {
		if !f.extraWriterReady(s, phase.ActiveAtSelection) {
			return 0, gh.ErrFiniteExtraDeferred
		}
		var err error
		pc, ready, err = phase.offer.Admit(proposal, c, allowed)
		if err != nil {
			return 0, err
		}
		if !ready {
			return 0, gh.ErrFiniteExtraDeferred
		}
	} else {
		pc, ready = f.provider.Permit(proposal, w.expansion, allowed)
		if !ready {
			var err error
			pc, ready, err = f.provider.FreshPermit(proposal, c, allowed)
			if err != nil || !ready {
				return 0, errors.Join(gh.ErrFiniteProviderUnavailable, err)
			}
		}
	}
	pc, ready = f.provider.FiniteSettlementContext(ctx, pc)
	if !ready {
		return 0, gh.ErrFiniteProviderUnavailable
	}
	if phase.Extra && (!f.extraWriterReady(s, phase.ActiveAtSelection) || !gh.FiniteExtraReservationAllowed(pc, time.Now())) {
		return 0, gh.ErrFiniteExtraDeferred
	}
	expiry, ok := gh.FiniteReservationDeadline(pc)
	if !ok {
		return 0, gh.ErrFiniteProviderUnavailable
	}
	pc, cancelPermit := context.WithDeadline(pc, expiry)
	defer cancelPermit()
	pc = gh.WithOrgRepository(pc, r)
	note := &orgHistoryAttempt{wide: true, quanta: 8, widerPullRequests: pick.widerPullRequests}
	pc = context.WithValue(pc, orgHistoryBatchKey{}, note)
	stage := &finiteLease{watch: w, epoch: epoch, lane: pick.lane, attempt: note, acquireUntil: acquireUntil}
	pc, end := gh.BeginOrgHistoryTurn(pc)
	defer end()
	pc = store.WithOrgHistorySQLClock(pc, gh.OrgHistorySQLClock(pc))
	acquire, stopAcquire := context.WithDeadline(pc, acquireUntil)
	defer stopAcquire()
	phase.Stage = "initial_confirmation"
	if e := c.ConfirmOrgRepository(acquire, r); e != nil {
		return 0, e
	}
	if pick.page {
		return 0, c.RunOrgContentTurn(pc, func(bound context.Context) error {
			return w.refillFinitePage(bound, s, c, pick, epoch, phase, acquireUntil)
		})
	}
	// No network while the source slot is owned. A busy regular owner keeps
	// priority; the lower-priority lane can try again without detaching a page.
	reserveCtx := acquire // wait outside the source slot; its callback performs only bounded SQLite work
	phase.Stage = "reserve"
	var confirmedCheckpoint *finiteExpectedCheckpoint
	reserve := func() error {
		return w.runSelected(ctx, reserveCtx, s, r, func(bound context.Context) error {
			actual, e := orgSchedulerState(bound, s, r)
			if e != nil {
				return e
			}
			if !allowed() || actual != pick.checkpoint {
				return errFiniteReservationChanged
			}
			var p orgSliceState
			compat, e := s.AnalyticsState(bound, orgSliceKey(r))
			if e != nil {
				return e
			}
			if json.Unmarshal([]byte(compat), &p) != nil {
				return errFiniteReservationChanged
			}
			// Read-only access to the operative checkpoint. A predecessor which
			// advanced independently is reconciled by its ordinary owner.
			active, e := fixedShadowState(bound, s, r)
			if e != nil {
				return errors.Join(errFiniteReservationChanged, e)
			}
			if active != "" {
				p = orgSliceState{}
				if json.Unmarshal([]byte(active), &p) != nil {
					return errFiniteReservationChanged
				}
			}
			shadowAtSelection, e := s.AnalyticsState(bound, orgFixedShadowKey(r.ID))
			if e != nil {
				return e
			}
			currentPair := finiteExpectedCheckpoint{compat: compat, shadow: shadowAtSelection}
			if confirmedCheckpoint == nil {
				confirmedCheckpoint = &currentPair
			} else if *confirmedCheckpoint != currentPair {
				return errFiniteReservationChanged
			}
			if p.Repo != r || p.Fixed == nil && p.Through != "" || pick.retry == 0 && len(p.Lanes[pick.lane].Pending) == 0 {
				return errFiniteReservationChanged
			}
			if p.Fixed != nil && (p.Fixed.validate(p) != nil || p.Fixed.Phase != "hydrate" && p.Fixed.Phase != "catchup") {
				return errFiniteReservationChanged
			}
			if pick.retry != 0 {
				due, n, e := orgDueNamedDebt(bound, s, p.debtPrefix(pick.lane), time.Now())
				if e != nil {
					return e
				}
				if due != pick.retry || n != pick.attempts {
					return errFiniteReservationChanged
				}
			}
			acquireUntil, bounded := bound.Deadline()
			if !bounded {
				return gh.ErrFiniteProviderUnavailable
			}
			bound = context.WithValue(bound, finiteAcquisitionDeadlineKey{}, acquireUntil)
			return f.writer(bound, func(child context.Context) error {
				return w.commitFiniteEpoch(child, r, epoch, func(bound context.Context) error {
					if phase.Extra && f.readyDemand.Load() > 1 {
						return gh.ErrFiniteExtraDeferred
					}
					if err := gh.FiniteReservationDecision(bound, 0, false); err != nil {
						return err
					}
					if !finiteMember(w.current, r) {
						return errFiniteReservationChanged
					}
					p.Next = 1 - pick.lane
					p.Lanes[pick.lane].RetryTurn = pick.retry == 0
					expected := finiteExpectedCheckpoint{compat, shadowAtSelection}
					bound = context.WithValue(bound, finiteCheckpointKey{}, expected)
					reserved, numbers, err := p.reserve(bound, s, pick.lane, pick.retry, pick.attempts, time.Now().UTC())
					if err != nil {
						return err
					}
					stage.state, stage.numbers = reserved, numbers
					stage.checkpoint, e = s.AnalyticsState(bound, orgSliceKey(r))
					if e == nil {
						stage.shadow, e = s.AnalyticsState(bound, orgFixedShadowKey(r.ID))
					}
					if e == nil && len(stage.numbers) > 0 {
						f.busy.Store(r.ID, stage)
					}
					return e
				})
			})
		})
	}
	var e error
	for {
		phase.Stage = "reserve"
		e = reserve()
		if e == nil || len(stage.numbers) > 0 {
			break
		}
		if gh.IsPendingFinitePrice(e) {
			// No source slot or SQLite transaction is held while this actual
			// charge settles. Retry the exact checkpoint under its original permit.
			began := time.Now()
			phase.Stage = "waiting_for_provider_cost"
			phase.PriceWaits++
			again, err := gh.AwaitPendingFinitePrice(reserveCtx, e)
			phase.PriceWaitMS += time.Since(began).Milliseconds()
			if err != nil {
				e = err
			}
			if again {
				continue
			}
		}
		// An extra eight PRs are optional. If the 24-parent transaction rolled
		// back and the ordinary 16 are still genuinely funded, retry the
		// unchanged source checkpoint once with its ordinary allowance.
		if note.widerPullRequests && reserveCtx.Err() == nil && allowed() && onlyLocalFiniteAdmission(e) &&
			(errors.Is(e, gh.ErrFiniteProviderUnavailable) || errors.Is(e, gh.ErrFiniteExtraDeferred)) &&
			gh.FiniteReservationDecision(reserveCtx, 16, true) == nil {
			note.widerPullRequests = false
			continue
		}
		break
	}
	if e != nil || len(stage.numbers) == 0 {
		return 0, e
	}
	defer f.busy.CompareAndDelete(r.ID, stage)
	phase.Reserved = len(stage.numbers)
	phase.Stage = "history_acquisition"
	pc = context.WithValue(pc, finiteLeaseKey{}, stage)
	pc = context.WithValue(pc, orgPayloadWitnessKey{}, &orgPayloadWitnesses{})
	if stage.state.Fixed != nil && stage.state.Fixed.Phase == "hydrate" {
		pc = context.WithValue(pc, orgFixedTargetKey{}, stage.state.Fixed)
	}
	owner, name, _ := strings.Cut(r.FullName, "/")
	e = c.RunOrgContentTurn(pc, func(bound context.Context) error {
		return orgHydrate(bound, s, c, r, owner, name, pick.lane, stage.numbers)
	})
	if e != nil {
		return 0, e
	}
	return stage.fetched, nil
}

type finiteTrySlot struct{}

var errFiniteSlotBusy = errors.New("finite history yields native writer")

func (l *finiteLease) settle(ctx context.Context, s *store.Store, c *gh.Client, allowed []int, items []gh.HistoryItem, apply func(context.Context) error) error {
	r := l.state.Repo
	w := l.watch
	phase, _ := ctx.Value(finitePhaseKey{}).(*finitePhase)
	if phase == nil {
		phase = &finitePhase{}
	}
	phase.Stage = "waiting_for_writer"
	owns := func() bool { held, _ := w.finite.busy.Load(r.ID); return held == l }
	confirm := func(call context.Context) error {
		phase.Stage = "parent_version_confirmation"
		if len(allowed) > 0 {
			if err := c.ConfirmFiniteVersions(call, r, allowed, items); err != nil {
				if l.retryPreemptedRead(call, err) {
					return errFiniteReconfirm
				}
				return err
			}
		}
		phase.Stage = "final_repo_confirmation"
		err := c.ConfirmOrgRepository(call, r)
		if l.retryPreemptedRead(call, err) {
			return errFiniteReconfirm
		}
		return err
	}
	return w.settleReadyFinite(ctx, s, r, l.epoch, l.acquireUntil, phase, owns, confirm, func(commit context.Context, begin func()) error {
		checkpoint, e := s.AnalyticsState(commit, orgSliceKey(r))
		if e != nil {
			return e
		}
		shadow, e := s.AnalyticsState(commit, orgFixedShadowKey(r.ID))
		if e != nil {
			return e
		}
		if shadow != l.shadow || checkpoint != l.checkpoint {
			return errFiniteReservationChanged
		}
		retained, e := s.FilterExcludedNumbers(commit, r.FullName, l.numbers)
		if e != nil {
			return e
		}
		if !slices.Equal(retained, allowed) {
			return errFiniteReservationChanged
		}
		if err := commit.Err(); err != nil {
			return err
		}
		begin()
		phase.Stage = "native_apply"
		if apply != nil {
			if e = apply(commit); e != nil {
				return e
			}
		}
		phase.Stage = "native_acknowledgement"
		ack := context.WithValue(commit, finiteCheckpointKey{}, finiteExpectedCheckpoint{compat: l.checkpoint, shadow: l.shadow})
		if e = l.state.applied(ack, s, l.lane, l.numbers); e != nil {
			return e
		}
		l.fetched = len(allowed)
		return nil
	})
}

func finiteMember(snap orgPublicSnapshot, r gh.OrgRepository) bool {
	for _, v := range snap.Repositories {
		if v.orgBinding == binding(r) && v.Visibility == "public" {
			return true
		}
	}
	return false
}
func (f *finiteHistory) writer(ctx context.Context, run func(context.Context) error) error {
	if !f.primary.TryRLock() {
		return errFiniteSlotBusy
	}
	defer f.primary.RUnlock()
	end, ok := f.writerWindow(time.Now())
	if !ok {
		return errFiniteSlotBusy
	}
	bound, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	return run(bound)
}

func (f *finiteHistory) writerWindow(now time.Time) (time.Time, bool) {
	end := now.Add(4 * time.Second)
	if due := f.nextPrimary.Load(); due != 0 {
		before := time.Unix(0, due).Add(-2 * time.Second)
		if before.Before(end) {
			end = before
		}
	}
	return end, end.Sub(now) >= 400*time.Millisecond
}

type finiteCheckpointKey struct{}
type finiteExpectedCheckpoint struct{ compat, shadow string }

func (w *orgWatch) finishFiniteFailure(ctx context.Context, s *store.Store, r finiteResult) error {
	e := r.err
	var stored error
	if at := gh.OrgRetryAt(e, time.Now()); at.After(time.Now()) {
		w.noteExpansionDeadline(at)
		save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		stored = w.persistExpansionDeadline(save, s)
		cancel()
	}
	if r.phase.Bound && gh.IsOrgIdentityError(e) {
		deny, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		deny = context.WithValue(deny, finiteWithdrawalKey{}, finiteWithdrawal{r.pick.repo, r.phase.Epoch})
		stored = errors.Join(stored, w.revoke(deny, s, r.pick.repo, e))
	}
	return stored
}
