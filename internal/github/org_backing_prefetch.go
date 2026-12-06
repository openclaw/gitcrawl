package github

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"sync/atomic"
	"time"
)

type backingPrefetchKey struct{}
type backingPrefetchAdmission struct {
	owner *Client
	repo  OrgRepository
	org   int64
	until time.Time
	scope [32]byte
	used  atomic.Bool
}

// WithOrgBackingPrefetch binds one optional, post-primary REST wave to the
// authenticated headroom that existed before the selected content turn.
func (c *Client) WithOrgBackingPrefetch(ctx context.Context) context.Context {
	repo, org, pinned := OrgHistoryPin(ctx)
	end, bounded := ctx.Deadline()
	if !pinned || org <= 0 || !repo.valid() || !bounded || time.Until(end) < 12*time.Second || c == nil || !c.orgExpansion || c.historyPairGraph != nil {
		return ctx
	}
	now := time.Now()
	core, gql, positive, proof := c.OrgExpansionDecision(now)
	if !positive || min(core, gql) < 128 || time.Until(proof.ValidUntil) < 12*time.Second {
		return ctx
	}
	if proof.ValidUntil.Before(end) {
		end = proof.ValidUntil
	}
	return context.WithValue(ctx, backingPrefetchKey{}, &backingPrefetchAdmission{owner: c, repo: repo, org: org, until: end, scope: proof.credentialScope})
}

type OrgBackingPrefetch struct {
	Rows                    []map[string]any
	Err                     error
	GraphDuration, JoinWait time.Duration
}

// FetchOrgHistoryWithBacking overlaps at most four already-reserved REST
// identities with their ordinary exact GraphQL operation. Only that operation
// owns graph quota or can earn content credit. All replies are joined first.
func (c *Client) FetchOrgHistoryWithBacking(ctx context.Context, owner, repo string, numbers []int, reporter Reporter) (HistoryBatch, OrgBackingPrefetch, error) {
	permit, _ := ctx.Value(backingPrefetchKey{}).(*backingPrefetchAdmission)
	identity, org, pinned := OrgHistoryPin(ctx)
	ordinary := func() (HistoryBatch, OrgBackingPrefetch, error) {
		b, e := c.FetchGraphQLHistory(ctx, owner, repo, numbers, reporter)
		return b, OrgBackingPrefetch{}, e
	}
	if permit == nil || permit.owner != c || !pinned || permit.repo != identity || permit.org != org || identity.FullName != owner+"/"+repo || len(numbers) == 0 || len(numbers) > 25 || time.Until(permit.until) < 8*time.Second || c.reserve == nil || !c.reserve.orgHalfWindow || c.tokenProvider == nil || !c.reserve.requestMu.TryLock() {
		return ordinary()
	}
	if !permit.used.CompareAndSwap(false, true) {
		c.reserve.requestMu.Unlock()
		return ordinary()
	}
	defer c.reserve.requestMu.Unlock()
	seen := map[int]bool{}
	for _, n := range numbers {
		if n < 1 || seen[n] {
			return HistoryBatch{}, OrgBackingPrefetch{}, errOrgIdentity
		}
		seen[n] = true
	}
	members := make([]OrgBackingMember, min(4, len(numbers)))
	for i := range members {
		members[i] = OrgBackingMember{Number: numbers[i]}
	}
	wave, abort := context.WithCancelCause(ctx)
	defer abort(nil)
	look, stop := context.WithDeadline(wave, permit.until)
	defer stop()
	rows := make([]map[string]any, len(members))
	var observed []backingQuotaObservation
	var restErr error
	done := make(chan struct{})
	wire := &orgHistoryPairWire{last: time.Now()}
	wrap := func(base *http.Client, side int) *http.Client {
		h := *base
		transport := h.Transport
		if transport == nil {
			transport = http.DefaultTransport
		}
		h.Transport = orgHistoryPairTransport{base: transport, wire: wire, repo: side}
		return &h
	}
	child := *c
	child.httpClient = wrap(c.httpClient, 1)
	pinnedProvider := func(call context.Context) (string, error) {
		token, e := c.tokenProvider(call)
		if e != nil {
			return "", e
		}
		if sha256.Sum256([]byte(token)) != permit.scope {
			abort(errPrefetchCredentialChanged)
			return "", errPrefetchCredentialChanged
		}
		return token, nil
	}
	child.tokenProvider = pinnedProvider
	child.reserve = newRateLimitReserve(c.reserve.reserve, nil)
	child.reserve.orgHalfWindow = true
	child.orgBalance = nil
	child.reserve.orgConcurrentSiblings = c.reserve.orgConcurrentSiblings + 1
	child.rateLimit = func(token string, q RateLimitSnapshot) {
		observed = append(observed, backingQuotaObservation{token, q})
	}
	OrgHistoryCount(ctx, "backing_prefetch_started", len(members))
	var restDuration time.Duration
	go func() {
		defer close(done)
		start := time.Now()
		restErr = child.backingIssueWaveOnFailure(look, owner, repo, members, rows, func(err error) {
			if !optionalBackingFailure(err) {
				abort(err)
			}
		})
		restDuration = time.Since(start)
		if restErr != nil && !optionalBackingFailure(restErr) {
			abort(restErr)
		}
	}()
	graphCtx := context.WithValue(wave, rateLimitRequestLockKey{}, c.reserve)
	graph := *c
	graph.httpClient = wrap(c.httpClient, 0)
	graph.tokenProvider = pinnedProvider
	graphStart := time.Now()
	batch, graphErr := graph.FetchGraphQLHistory(graphCtx, owner, repo, numbers, reporter)
	graphDone := time.Now()
	if graphErr != nil {
		abort(graphErr)
	}
	<-done
	timingResult := OrgBackingPrefetch{GraphDuration: graphDone.Sub(graphStart), JoinWait: time.Since(graphDone)}
	OrgHistoryCount(ctx, "backing_prefetch_rest_stage_ms", int(restDuration.Milliseconds()))
	OrgHistoryCount(ctx, "backing_prefetch_graph_stage_ms", int(timingResult.GraphDuration.Milliseconds()))
	OrgHistoryCount(ctx, "backing_prefetch_join_wait_ms", int(timingResult.JoinWait.Milliseconds()))
	timing := wire.result()
	OrgHistoryCount(ctx, "backing_prefetch_http_overlap_ms", int(timing.OverlapMS))
	OrgHistoryCount(ctx, "backing_prefetch_content_http_overlap_ms", int(timing.ContentOverlapMS))
	publishBackingQuota([][]backingQuotaObservation{observed}, func(token string, q RateLimitSnapshot) {
		if q.Resource == "core" {
			c.reserve.observe(q)
		}
		if c.rateLimit != nil {
			c.rateLimit(token, q)
		}
	}, time.Now())
	if restErr != nil && !optionalBackingFailure(restErr) {
		timingResult.Rows = rows
		timingResult.Err = restErr
		return HistoryBatch{}, timingResult, graphErr
	}
	if errors.Is(context.Cause(wave), errPrefetchCredentialChanged) && ctx.Err() == nil && optionalBackingFailure(graphErr) {
		OrgHistoryCount(ctx, "backing_prefetch_discarded", len(rows))
		// The ordinary operation restarts only after both old-credential
		// branches have joined. Their planning observation is not reused.
		clean := context.WithValue(ctx, rateLimitRequestLockKey{}, c.reserve)
		begin := time.Now()
		b, e := c.FetchGraphQLHistory(clean, owner, repo, numbers, reporter)
		timingResult.GraphDuration += time.Since(begin)
		return b, timingResult, e
	}
	if graphErr != nil {
		OrgHistoryCount(ctx, "backing_prefetch_discarded", len(rows))
		return HistoryBatch{}, timingResult, graphErr
	}
	if restErr != nil {
		OrgHistoryCount(ctx, "backing_prefetch_discarded", len(rows))
		return batch, timingResult, nil
	}
	timingResult.Rows = rows
	return batch, timingResult, nil
}

var errPrefetchCredentialChanged = errors.New("provider credential changed before optional backing request")

// Every leaf must be an optional cancellation. Independent provider limits,
// identity failures and source errors survive cancellation by a sibling.
func optionalBackingFailure(err error) bool {
	if err == nil {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, v := range joined.Unwrap() {
			if !optionalBackingFailure(v) {
				return false
			}
		}
		return true
	}
	if e := errors.Unwrap(err); e != nil {
		return optionalBackingFailure(e)
	}
	return err == context.Canceled || err == context.DeadlineExceeded || err == errOrgBackingShortWindow || err == errPrefetchCredentialChanged
}

func MatchOrgPrefetchedBacking(row, thread map[string]any) (bool, error) {
	if row == nil || thread == nil {
		return false, nil
	}
	node, ok := row["node_id"].(string)
	if !ok || !orgNodeID.MatchString(node) || thread["node_id"] != node {
		return false, errOrgIdentity
	}
	a, _ := row["updated_at"].(string)
	b, _ := thread["updated_at"].(string)
	at, e := time.Parse(time.RFC3339Nano, a)
	bt, f := time.Parse(time.RFC3339Nano, b)
	return e == nil && f == nil && at.Equal(bt), nil
}
