package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

var errAnalyticsIncomplete = errors.New("analytics coverage remains incomplete")

// Preserve cancellation and completeness identity without returning provider prose.
type analyticsCommandError struct{ cause error }

func (e *analyticsCommandError) Error() string {
	if errors.Is(e.cause, errAnalyticsIncomplete) {
		return errAnalyticsIncomplete.Error()
	}
	class, message, _ := gh.HistoryFailureDetails(e.cause)
	return fmt.Sprintf("analytics collection failed (%s): %s", class, message)
}

func (e *analyticsCommandError) Unwrap() error { return e.cause }

const (
	analyticsPollInterval = 2 * time.Minute
	analyticsCoreReserve  = 1500
	// Keep another 1500 points available to ordinary capture above its floor.
	analyticsReviewReserve   = 3000
	analyticsReviewWorkers   = 32
	analyticsReviewBatch     = 8
	analyticsReviewWave      = analyticsReviewWorkers * analyticsReviewBatch
	analyticsReviewWaveBytes = 16 << 20
)

type analyticsMetricsKey struct{}
type analyticsWorkMetrics struct {
	busy, maxBusy, bytes, points, attempted, recovered, providerMillis, dbMillis, workerMillis atomic.Int64
}

func (m *analyticsWorkMetrics) enter() func() {
	start := time.Now()
	busy := m.busy.Add(1)
	for old := m.maxBusy.Load(); busy > old; old = m.maxBusy.Load() {
		if m.maxBusy.CompareAndSwap(old, busy) {
			break
		}
	}
	return func() { m.workerMillis.Add(time.Since(start).Milliseconds()); m.busy.Add(-1) }
}

func (a *App) analyticsUpdateLog(err error) {
	event := "github_update_complete"
	fields := map[string]any{"at": time.Now().UTC().Format(time.RFC3339Nano)}
	if err != nil {
		event = "github_update_failed"
		if errors.Is(err, errAnalyticsIncomplete) {
			event = "github_coverage_pending"
			fields["error"] = errAnalyticsIncomplete.Error()
		} else {
			class, message, _ := gh.HistoryFailureDetails(err)
			fields["error_class"] = class
			fields["error"] = message
		}
	}
	fields["event"] = event
	encoded, _ := json.Marshal(fields)
	fmt.Fprintln(a.Stderr, string(encoded))
}

func migrateAnalyticsLanes(ctx context.Context, s *store.Store, repository string) error {
	// runAnalytics initializes coverage from a verified phase=complete discovery
	// receipt before any cycle. A partial checkpoint alone cannot certify a
	// historical baseline; missing baseline evidence must remain an error.
	marker := "independent_lanes:" + repository
	value, err := s.AnalyticsState(ctx, marker)
	if err != nil || value != "" {
		return err
	}
	value, err = s.AnalyticsState(ctx, "updates:"+repository)
	if err != nil {
		return err
	}
	var legacy updateCheckpoint
	if value != "" {
		if err = json.Unmarshal([]byte(value), &legacy); err != nil {
			return err
		}
	}
	through, err := s.AnalyticsState(ctx, "through:"+repository)
	if err != nil {
		return err
	}
	if through == "" {
		if err = s.DB().QueryRowContext(ctx, "SELECT through FROM "+s.CurrentSource(ctx, "analytics_coverage")+" WHERE repository=?", repository).Scan(&through); err != nil {
			return fmt.Errorf("verified historical coverage watermark required: %w", err)
		}
	}
	var verifiedThrough string
	if err = s.DB().QueryRowContext(ctx, "SELECT through FROM "+s.CurrentSource(ctx, "analytics_coverage")+" WHERE repository=?", repository).Scan(&verifiedThrough); err != nil {
		return err
	}
	if _, err = time.Parse(time.RFC3339Nano, verifiedThrough); err != nil {
		return fmt.Errorf("invalid verified historical watermark: %w", err)
	}
	return s.WithTx(ctx, func(tx *store.Store) error {
		// through retains the previous verified baseline even when a transient
		// post-upgrade failure temporarily clears complete before migration.
		if err := tx.SetAnalyticsState(ctx, "core_baseline_verified:"+repository, "1"); err != nil {
			return err
		}
		for i, kind := range []string{"issues", "pullRequests"} {
			cp := updateCheckpoint{}
			laneThrough := through
			if legacy.Started != "" {
				if legacy.Kind > i {
					laneThrough = legacy.Started
					total := legacy.Issues
					if i == 1 {
						total = legacy.PRs
					}
					encodedTotal, _ := json.Marshal(total)
					if err := tx.SetAnalyticsState(ctx, "total:"+repository+":"+kind, string(encodedTotal)); err != nil {
						return err
					}
				} else {
					cp = legacy
					cp.Kind = i
					if legacy.Kind < i {
						cp.Cursor = ""
					}
				}
			}
			encoded := ""
			if cp.Started != "" {
				b, _ := json.Marshal(cp)
				encoded = string(b)
			}
			if err := tx.SetAnalyticsState(ctx, "updates:"+repository+":"+kind, encoded); err != nil {
				return err
			}
			if err := tx.SetAnalyticsState(ctx, "through:"+repository+":"+kind, laneThrough); err != nil {
				return err
			}
		}
		// The original receipt/checkpoint is retained for historical evidence.
		return tx.SetAnalyticsState(ctx, marker, time.Now().UTC().Format(time.RFC3339Nano))
	})
}

func (a *App) orgPrimaryCycle(ctx context.Context, s *store.Store, c *gh.Client, w *orgWatch, primary gh.OrgRepository, owner, repo string) (cycleErr, confirmationErr error) {
	bound, cancel := context.WithCancel(gh.WithOrgRepository(ctx, primary))
	defer cancel()
	var once sync.Once
	var denial, revokeErr error
	bound = gh.WithOrgDenialHandler(bound, func(cause error) {
		once.Do(func() {
			// Cancel admission and in-flight content transactions first. Only
			// denial/attempt receipts use an independent, bounded context.
			cancel()
			denial = cause
			receipt, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer stop()
			revokeErr = w.revoke(receipt, s, primary, scopeAssertion("primary_dispatch_denial", "unresolved", nil, cause))
		})
	})
	err := a.analyticsCycle(bound, s, c, owner, repo)
	// All workers and receipts are joined. Report the loss of confirmation
	// to the poll so a completed withdrawal does not rotate the generation
	// twice. If withdrawal failed, leave its existing final retry enabled.
	if revokeErr == nil {
		confirmationErr = denial
	}
	if denial != nil && !gh.IsOrgIdentityError(err) {
		err = errors.Join(denial, err)
	}
	return errors.Join(err, revokeErr), confirmationErr
}

func (a *App) analyticsCycle(ctx context.Context, s *store.Store, c *gh.Client, owner, repo string) error {
	nextCore := time.Now().Add(analyticsPollInterval)
	repository := owner + "/" + repo
	if err := migrateAnalyticsLanes(ctx, s, repository); err != nil {
		return err
	}
	// Ordinary capture and its retry obligations always go first. Historical
	// review enrichment uses only the remaining time before the next core poll.
	due, err := s.DueAnalyticsRetries(ctx, repository, time.Now().UTC().Format(time.RFC3339Nano), 8, "graphql_history")
	if err != nil {
		return err
	}
	if err = a.analyticsNumbers(ctx, s, owner, repo, due, false, "graphql_history"); err != nil {
		return err
	}
	var failures []error
	for i, kind := range []string{"issues", "pullRequests"} {
		if err = a.analyticsLane(ctx, s, c, owner, repo, kind, i); err != nil {
			failures = append(failures, err)
			if gh.IsOrgIdentityError(err) {
				return errors.Join(failures...)
			}
		}
		if ctx.Err() != nil {
			return errors.Join(append(failures, ctx.Err())...)
		}
	}
	var through string
	baseline, err := s.AnalyticsState(ctx, "core_baseline_verified:"+repository)
	if err != nil {
		return err
	}
	complete := baseline == "1" && len(failures) == 0
	var totals [2]int
	// Preserve last verified totals until this lane obtains a new provider count.
	_ = s.DB().QueryRowContext(ctx, "SELECT issues,pull_requests FROM "+s.CurrentSource(ctx, "analytics_coverage")+" WHERE repository=?", repository).Scan(&totals[0], &totals[1])
	for i, kind := range []string{"issues", "pullRequests"} {
		at, e := s.AnalyticsState(ctx, "through:"+repository+":"+kind)
		if e != nil {
			return e
		}
		if through == "" || at < through {
			through = at
		}
		value, e := s.AnalyticsState(ctx, "total:"+repository+":"+kind)
		if e != nil {
			return e
		}
		if value != "" {
			if e = json.Unmarshal([]byte(value), &totals[i]); e != nil {
				return e
			}
		}
	}
	outstanding, err := s.AnalyticsCoreOutstanding(ctx, repository)
	if err != nil {
		return err
	}
	complete = complete && outstanding == 0
	finishCoverage := gh.BeginOrgPrimaryStage(ctx, "primary_coverage_publication")
	err = s.WithTx(ctx, func(tx *store.Store) error {
		if e := tx.SaveAnalyticsCoverage(ctx, repository, through, totals[0], totals[1]); e != nil {
			return e
		}
		if e := tx.SetAnalyticsCoverageComplete(ctx, repository, complete); e != nil {
			return e
		}
		return tx.SetAnalyticsState(ctx, "through:"+repository, through)
	})
	finishCoverage()
	if err != nil {
		return err
	}
	reviewErr := a.analyticsReviewRecovery(ctx, s, c, owner, repo, nextCore.Add(-5*time.Second))
	if len(failures) > 0 {
		return errors.Join(append(failures, reviewErr)...)
	}
	if !complete {
		return errors.Join(fmt.Errorf("%w: core_unresolved=%d", errAnalyticsIncomplete, outstanding), reviewErr)
	}
	return reviewErr
}

// Fill the time formerly spent idle with bounded, quota-checked waves through
// the existing executor. Each scan chunk and item receipt remains durable.
func (a *App) analyticsReviewRecovery(ctx context.Context, s *store.Store, c *gh.Client, owner, repo string, deadline time.Time) (resultErr error) {
	window, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	yield := func(err error) error {
		if ctx.Err() == nil && window.Err() == context.DeadlineExceeded && analyticsCancellationOnly(err) {
			fmt.Fprintf(a.Stderr, "{\"event\":\"review_state_yield\",\"at\":%q}\n", time.Now().UTC().Format(time.RFC3339Nano))
			return nil
		}
		return err
	}
	repository := owner + "/" + repo
	var progress store.ReviewStateRecovery
	bytesPerItem := int64(64 << 10)
	haveProgress, quotaBlocked := false, false
	defer func() {
		if !haveProgress {
			return
		}
		// Cancellation cannot erase the last committed scan or completed items.
		receiptCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := s.SaveReviewStateCoverage(receiptCtx, repository, progress); err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
		var pending int
		if err := s.DB().QueryRowContext(receiptCtx, "SELECT pending_items FROM analytics_review_state_coverage WHERE repository=?", repository).Scan(&pending); err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
		encoded, _ := json.Marshal(map[string]any{"event": "review_state_progress", "at": time.Now().UTC().Format(time.RFC3339Nano), "scanned": progress.Scanned, "ceiling": progress.Ceiling, "queued": progress.Queued, "pending_items": pending, "scan_complete": progress.Done, "complete": progress.Done && pending == 0})
		fmt.Fprintln(a.Stderr, string(encoded))
	}()
	for time.Until(deadline) > 5*time.Second {
		if err := window.Err(); err != nil {
			return yield(err)
		}
		next, err := s.SeedReviewStateRecovery(window, repository, 5000)
		if err != nil {
			return yield(err)
		}
		progress, haveProgress = next, true
		// Persist progress even if quota is exhausted or the process is stopped.
		if err = s.SaveReviewStateCoverage(window, repository, progress); err != nil {
			return yield(err)
		}
		if quotaBlocked {
			if progress.Done {
				return nil
			}
			continue
		}
		due, err := s.DueReviewStateWork(window, repository, time.Now().UTC().Format(time.RFC3339Nano), analyticsReviewWave)
		if err != nil {
			return yield(err)
		}
		if len(due) == 0 {
			if progress.Done {
				return nil
			}
			continue
		}
		observedQuota, rawQuota, err := c.AnalyticsRateLimit(window)
		if err != nil {
			gh.ReportOrgDenial(window, err)
			if window.Err() != nil {
				return yield(err)
			}
			class, message, _ := gh.HistoryFailureDetails(err)
			fmt.Fprintf(a.Stderr, "{\"event\":\"review_state_quota_deferred\",\"at\":%q,\"error_class\":%q,\"error\":%q}\n", time.Now().UTC().Format(time.RFC3339Nano), class, message)
			quotaBlocked = true
			continue
		}
		budget, quota, err := analyticsReviewBudget([]gh.RateLimitSnapshot{observedQuota}, time.Now())
		if err != nil {
			fmt.Fprintf(a.Stderr, "{\"event\":\"review_state_quota_deferred\",\"at\":%q,\"error\":%q}\n", time.Now().UTC().Format(time.RFC3339Nano), err.Error())
			quotaBlocked = true
			continue
		}
		budget = min(budget, int(analyticsReviewWaveBytes/bytesPerItem))
		if budget > 0 && budget < len(due) {
			// Retry fairness is relative to actual admitted work, including
			// a smaller point/byte budget, not the maximum wave size.
			due, err = s.DueReviewStateWork(window, repository, time.Now().UTC().Format(time.RFC3339Nano), budget)
			if err != nil {
				return yield(err)
			}
		}
		encoded, _ := json.Marshal(map[string]any{"event": "review_state_quota", "at": time.Now().UTC().Format(time.RFC3339Nano), "limit": quota.Limit, "remaining": quota.Remaining, "reset_at": quota.ResetAt, "provider_remaining": rawQuota.Remaining, "provider_reset_at": rawQuota.ResetAt, "reserve": analyticsReviewReserve, "wave_items": min(len(due), budget)})
		fmt.Fprintln(a.Stderr, string(encoded))
		if budget == 0 {
			quotaBlocked = true
			continue
		}
		// Item-level reserve failures are durably queued and absorbed by
		// analyticsIsolatedBatch; the next wave reprobes quota and keeps scanning.
		// Remaining errors include unrecorded storage failures, not safe deferrals.
		metrics := &analyticsWorkMetrics{}
		waveStarted := time.Now()
		err = a.analyticsNumbers(context.WithValue(window, analyticsMetricsKey{}, metrics), s, owner, repo, due[:min(len(due), budget)], false, "review_state")
		if metrics.attempted.Load() > 0 {
			bytesPerItem = max(bytesPerItem, metrics.bytes.Load()/metrics.attempted.Load())
		}
		measured, _ := json.Marshal(map[string]any{"event": "review_state_wave", "at": time.Now().UTC().Format(time.RFC3339Nano), "elapsed_ms": time.Since(waveStarted).Milliseconds(), "workers": analyticsReviewWorkers, "max_busy_workers": metrics.maxBusy.Load(), "busy_worker_ms": metrics.workerMillis.Load(), "attempted_items": metrics.attempted.Load(), "recovered_items": metrics.recovered.Load(), "response_bytes": metrics.bytes.Load(), "reported_points": metrics.points.Load(), "provider_ms": metrics.providerMillis.Load(), "db_ms": metrics.dbMillis.Load(), "byte_budget": analyticsReviewWaveBytes})
		fmt.Fprintln(a.Stderr, string(measured))
		if err != nil {
			return yield(err)
		}
	}
	return ctx.Err()
}

// Joined storage/receipt errors must never disappear behind a window timeout.
func analyticsCancellationOnly(err error) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			if !analyticsCancellationOnly(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return analyticsCancellationOnly(wrapped.Unwrap())
	}
	return err == context.Canceled || err == context.DeadlineExceeded
}

func analyticsReviewBudget(limits []gh.RateLimitSnapshot, now time.Time) (int, gh.RateLimitSnapshot, error) {
	for _, quota := range limits {
		if quota.Resource != "graphql" {
			continue
		}
		if quota.Limit <= 0 || quota.Remaining < 0 || !quota.ResetAt.After(now) {
			return 0, quota, fmt.Errorf("fresh GraphQL quota required for review recovery")
		}
		// A conservative admission margin limits in-flight overshoot. Native
		// request guards recheck actual remaining quota before every request.
		return min(analyticsReviewWave, max(0, quota.Remaining-analyticsReviewReserve)/32), quota, nil
	}
	return 0, gh.RateLimitSnapshot{}, fmt.Errorf("GraphQL quota unavailable for review recovery")
}

func (a *App) analyticsNumbers(ctx context.Context, s *store.Store, owner, repo string, numbers []int, discovery bool, operation string) (resultErr error) {
	var err error
	numbers, err = s.FilterExcludedNumbers(ctx, owner+"/"+repo, numbers)
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	var failures []error
	// Every return, including cancelled admission, waits for durable receipts.
	defer func() {
		wg.Wait()
		resultErr = errors.Join(append(failures, resultErr)...)
	}()
	workers, batchSize := 8, 2
	if operation == "review_state" {
		workers, batchSize = analyticsReviewWorkers, analyticsReviewBatch
	}
	slots := make(chan struct{}, workers)
	var mu sync.Mutex
	for i := 0; i < len(numbers); i += batchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		var part []int
		for _, n := range numbers[i:min(i+batchSize, len(numbers))] {
			if discovery {
				// Review-only recovery must not defer a newly discovered core edit.
				// If this core attempt fails, it creates graphql_history retry state
				// and every later overlap skips it until the bounded scheduler retries.
				deferred, e := s.AnalyticsItemQueued(ctx, owner+"/"+repo, n)
				if e != nil {
					return e
				}
				if deferred {
					continue
				}
			}
			part = append(part, n)
		}
		if len(part) == 0 {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			<-slots
			return err
		}
		wg.Add(1)
		go func(part []int) {
			defer wg.Done()
			defer func() { <-slots }()
			if metrics, ok := ctx.Value(analyticsMetricsKey{}).(*analyticsWorkMetrics); ok {
				defer metrics.enter()()
			}
			if e := a.analyticsIsolatedBatch(ctx, s, owner, repo, part, operation); e != nil {
				mu.Lock()
				failures = append(failures, e)
				mu.Unlock()
			}
		}(part)
	}
	return nil
}

func (a *App) analyticsIsolatedBatch(ctx context.Context, s *store.Store, owner, repo string, numbers []int, operation string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	bounded, cancel := context.WithTimeout(ctx, 2*time.Minute)
	err := a.syncAnalyticsBatch(bounded, s, owner, repo, numbers, operation)
	gh.ReportOrgDenial(ctx, err) // includes identity failures from the local projector
	cancel()
	if err == nil {
		return nil
	}
	// syncAnalyticsBatch has already recorded the item debt. A repository
	// identity failure also needs to reach the grant owner; never absorb or
	// retry it as an isolated item failure, even inside a joined error.
	if ctx.Err() != nil || gh.IsOrgIdentityError(err) {
		return err
	}
	// Persisted failure receipts allow splitting all rejected batches, including
	// partial/invalid connections. A poison item cannot block its healthy peer.
	if len(numbers) > 1 {
		var failures []error
		for _, n := range numbers {
			if e := a.analyticsIsolatedBatch(ctx, s, owner, repo, []int{n}, operation); e != nil {
				failures = append(failures, e)
				if gh.IsOrgIdentityError(e) {
					break
				}
			}
		}
		return errors.Join(failures...)
	}
	queued, e := s.AnalyticsItemQueued(ctx, owner+"/"+repo, numbers[0], operation)
	if e != nil {
		return errors.Join(err, e)
	}
	if !queued {
		return err
	} // Never advance past an unrecorded failure.
	return nil
}

func (a *App) analyticsLane(ctx context.Context, s *store.Store, c *gh.Client, owner, repo, kind string, index int) error {
	repository := owner + "/" + repo
	key := "updates:" + repository + ":" + kind
	value, err := s.AnalyticsState(ctx, key)
	if err != nil {
		return err
	}
	var cp updateCheckpoint
	if value != "" {
		if err = json.Unmarshal([]byte(value), &cp); err != nil {
			return err
		}
	}
	if cp.Started == "" {
		through, e := s.AnalyticsState(ctx, "through:"+repository+":"+kind)
		if e != nil {
			return e
		}
		at, e := time.Parse(time.RFC3339Nano, through)
		if e != nil {
			return e
		}
		cp = updateCheckpoint{Started: time.Now().UTC().Format(time.RFC3339Nano), Since: at.Add(-5 * time.Minute).Format(time.RFC3339Nano), Kind: index}
	}
	since, err := time.Parse(time.RFC3339Nano, cp.Since)
	if err != nil {
		return err
	}
	for pages := 0; pages < 2; pages++ {
		started := time.Now().UTC().Format(time.RFC3339Nano)
		page, e := c.UpdatedNumbers(ctx, owner, repo, kind, cp.Cursor, since)
		gh.ReportOrgDenial(ctx, e)
		attempt := store.AnalyticsAttempt{Repository: repository, Operation: "discover_" + kind, StartedAt: started, FinishedAt: time.Now().UTC().Format(time.RFC3339Nano), Status: "success", Evidence: json.RawMessage(`{}`)}
		if e != nil {
			attempt.Status = "failed"
			attempt.ErrorClass, attempt.ErrorText, attempt.Evidence = gh.HistoryFailureDetailsForContext(ctx, e)
		}
		receiptCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		writeErr := s.RecordAnalyticsAttempt(receiptCtx, attempt)
		cancel()
		if e != nil || writeErr != nil {
			return errors.Join(e, writeErr)
		}
		if e = a.analyticsNumbers(ctx, s, owner, repo, page.Numbers, true, "graphql_history"); e != nil {
			return e
		}
		done := !page.More || (!page.Oldest.IsZero() && page.Oldest.Before(since))
		if !done {
			cp.Cursor = page.Cursor
		}
		if e = s.WithTx(ctx, func(tx *store.Store) error {
			count, _ := json.Marshal(page.Total)
			if e := tx.SetAnalyticsState(ctx, "total:"+repository+":"+kind, string(count)); e != nil {
				return e
			}
			if done {
				if e := tx.SetAnalyticsState(ctx, "through:"+repository+":"+kind, cp.Started); e != nil {
					return e
				}
				return tx.SetAnalyticsState(ctx, key, "")
			}
			encoded, _ := json.Marshal(cp)
			return tx.SetAnalyticsState(ctx, key, string(encoded))
		}); e != nil {
			return e
		}
		fmt.Fprintf(a.Stderr, "{\"event\":\"github_update_page\",\"at\":%q,\"kind\":%q,\"threads\":%d}\n", time.Now().UTC().Format(time.RFC3339Nano), kind, len(page.Numbers))
		if done {
			return nil
		}
	}
	return nil
}
