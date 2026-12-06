package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

var ErrFiniteProviderUnavailable = errors.New("finite history waits for verified shared provider budget")
var ErrFiniteProviderYield = errors.New("finite history yielded provider priority to foreground work")

type finiteProviderRetry struct{ until time.Time }

func (e *finiteProviderRetry) Error() string { return "provider cooldown is active on this source" }

type finiteOwnerKey struct{}
type finitePermitKey struct{}
type finiteHeldKey struct{}
type finiteSpendKey struct{}
type finiteSpend struct {
	// A response may release only its own debit against this exact guard
	// revision. An intervening provider balance is independent evidence.
	lowerRevision          uint64
	lowerReset             time.Time
	lowerLimit, lowerDebit int
	ended                  time.Time
	at                     time.Time
	scope                  [32]byte
	resource               string
	cost                   int
	measured               bool
}
type finiteResource struct {
	foreground, waiting int
	low                 map[uint64]context.CancelCauseFunc
}
type OrgFiniteProvider struct {
	planningWindow              *finitePermit
	pagesMu                     sync.Mutex
	pages                       map[int64][]*orgBackingIssuePage
	pageEpochs                  map[int64]uint64
	verified                    map[finiteBalanceKey]OrgQuotaWindow
	receiptBook                 orgObservedBalance
	decisions                   map[string]int64
	lastProbe                   time.Time
	retired                     atomic.Bool
	lower                       map[finiteBalanceKey]RateLimitSnapshot
	lowerRevisions              map[finiteBalanceKey]uint64
	exactOpenings               map[finiteBalanceKey]uint64
	lastGraphRelease            map[finiteBalanceKey]finiteGraphRelease
	metrics                     finiteWires
	mu                          sync.Mutex
	changed                     chan struct{}
	seq                         uint64
	core, graph                 finiteResource
	charges                     []*finiteSpend
	incompleteBefore, notBefore time.Time
	onThrottle                  func(time.Time)
}

func WithOrgFiniteProvider(ctx context.Context, onThrottle func(time.Time)) (context.Context, *OrgFiniteProvider) {
	o := &OrgFiniteProvider{changed: make(chan struct{}), onThrottle: onThrottle}
	o.core.low = map[uint64]context.CancelCauseFunc{}
	o.graph.low = map[uint64]context.CancelCauseFunc{}
	return context.WithValue(ctx, finiteOwnerKey{}, o), o
}

type finitePermit struct {
	coreAt, graphAt time.Time
	reserve, extra  int
	probeOnly       bool
	scope           [32]byte
	from, until     time.Time
	core, graph     int
	allowed         func() bool
}

func (o *OrgFiniteProvider) Permit(ctx context.Context, c *Client, allowed func() bool) (context.Context, bool) {
	now := time.Now()
	core, graph, ok, d := c.OrgExpansionDecision(now)
	if !ok || min(core, graph) < 128 || d.observedFrom.IsZero() || time.Until(d.ValidUntil) < 10*time.Second || allowed == nil || !allowed() {
		return ctx, false
	}
	p := &finitePermit{reserve: c.reserve.reserve, extra: c.reserve.orgConcurrentSiblings, scope: d.credentialScope, from: d.observedFrom, until: d.ValidUntil, core: core, graph: graph, allowed: allowed}
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.room(p, "core", 32, now) || !o.room(p, "graphql", 32, now) {
		return ctx, false
	}
	o.rememberFiniteRoom(p)
	return context.WithValue(ctx, finitePermitKey{}, p), true
}
func (o *OrgFiniteProvider) signal() { close(o.changed); o.changed = make(chan struct{}) }
func (o *OrgFiniteProvider) prune(now time.Time) {
	cutoff := now.Add(-orgQuotaFreshness - time.Second)
	retained := o.charges[:0]
	for _, v := range o.charges {
		if !v.ended.IsZero() && v.ended.Before(cutoff) {
			continue
		}
		retained = append(retained, v)
	}
	clear(o.charges[len(retained):])
	o.charges = retained
	for k, b := range o.lower {
		if !b.ResetAt.After(now) {
			delete(o.lower, k)
			delete(o.lowerRevisions, k)
			delete(o.exactOpenings, k)
			delete(o.lastGraphRelease, k)
		}
	}
}
func (o *OrgFiniteProvider) room(p *finitePermit, resource string, cost int, now time.Time) bool {
	left, known := o.finiteAvailable(p, resource, now)
	return known && left >= cost
}
func (o *OrgFiniteProvider) finiteAvailable(p *finitePermit, resource string, now time.Time) (int, bool) {
	if !now.Before(p.until) || now.Before(o.notBefore) || !p.from.After(o.incompleteBefore) {
		return 0, false
	}
	left := p.core
	if resource == "graphql" {
		left = p.graph
	}
	origin := p.from
	if resource == "core" && !p.coreAt.IsZero() {
		origin = p.coreAt
	}
	if resource == "graphql" && !p.graphAt.IsZero() {
		origin = p.graphAt
	}
	for _, v := range o.charges {
		if v.resource != resource || v.at.Before(origin) && !v.ended.IsZero() && !v.ended.After(origin) {
			continue
		}
		if v.scope != p.scope || !v.measured {
			return 0, false
		}
		left -= v.cost
	}
	if q, ok := o.lower[finiteBalanceKey{p.scope, resource}]; ok && q.ResetAt.After(now) {
		left = min(left, q.Remaining-max(p.reserve, (q.Limit+1)/2)-p.extra)
	}
	return left, true
}

// A regular primary GraphQL call may need a real REST rate-limit observation.
// This free probe does not spend a core content unit. Let the admitted primary
// read it immediately without canceling unrelated, funded REST history. A
// real primary core request still has its normal preemption priority.
func enterFiniteRequest(ctx context.Context, resource string, cost int) (context.Context, func(), error) {
	held, _ := ctx.Value(finiteHeldKey{}).(int)
	primary, _ := ctx.Value(primaryHTTPActivityKey{}).(*OrgHistoryActivity)
	permit, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	if o != nil && !o.retired.Load() && resource == "core" && cost == 0 && held&2 != 0 && primary != nil && permit == nil {
		o.mu.Lock()
		defer o.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return ctx, func() {}, err
		}
		if time.Now().Before(o.notBefore) {
			return ctx, func() {}, &finiteProviderRetry{until: o.notBefore}
		}
		if len(o.core.low) > 0 {
			o.decisionLocked("primary_graph_quota_probe_with_finite_core")
		}
		// Older finite reads may finish. New finite REST reads wait until
		// the primary's actual balance response has been consumed.
		o.core.foreground++
		o.signal()
		return context.WithValue(ctx, finiteHeldKey{}, held|1), func() { o.mu.Lock(); o.core.foreground--; o.signal(); o.mu.Unlock() }, nil
	}
	return enterFiniteProvider(ctx, resource)
}

func enterFiniteProvider(ctx context.Context, resource string) (context.Context, func(), error) {
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	bit := 1
	if resource == "graphql" {
		bit = 2
	} else if resource != "core" {
		return ctx, func() {}, nil
	}
	held, _ := ctx.Value(finiteHeldKey{}).(int)
	if o == nil || o.retired.Load() || held&bit != 0 {
		return ctx, func() {}, nil
	}
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if p != nil && (!time.Now().Before(p.until) || !p.allowed()) {
		return ctx, func() {}, ErrFiniteProviderUnavailable
	}
	o.mu.Lock()
	lane := &o.core
	if bit == 2 {
		lane = &o.graph
	}
	waitStart := time.Now()
	if p == nil {
		lane.waiting++
		o.signal()
	}
	for {
		if e := ctx.Err(); e != nil {
			if p == nil {
				lane.waiting--
				o.signal()
			}
			o.mu.Unlock()
			return ctx, func() {}, e
		}
		if time.Now().Before(o.notBefore) {
			if p == nil {
				lane.waiting--
				o.signal()
			}
			until := o.notBefore
			o.mu.Unlock()
			return ctx, func() {}, &finiteProviderRetry{until: until}
		}
		if p == nil && len(lane.low) == 0 {
			lane.waiting--
			lane.foreground++
			o.signal()
			o.mu.Unlock()
			return context.WithValue(ctx, finiteHeldKey{}, held|bit), func() { o.mu.Lock(); lane.foreground--; o.signal(); o.mu.Unlock() }, nil
		}
		limit := 4
		if bit == 2 {
			limit = 1
		}
		if p != nil && lane.waiting == 0 && lane.foreground == 0 && len(lane.low) < limit {
			if !time.Now().Before(p.until) {
				o.mu.Unlock()
				return ctx, func() {}, ErrFiniteProviderUnavailable
			}
			o.seq++
			id := o.seq
			bound, stop := context.WithCancelCause(ctx)
			lane.low[id] = stop
			o.mu.Unlock()
			return context.WithValue(bound, finiteHeldKey{}, held|bit), func() { stop(nil); o.mu.Lock(); delete(lane.low, id); o.signal(); o.mu.Unlock() }, nil
		}
		wake := o.changed
		waited := time.Now()
		blockedByFinite := p != nil && lane.waiting == 0 && lane.foreground == 0 && len(lane.low) >= limit
		// Foreground requests retain their established parallelism. Give an
		// admitted lower-priority wire a short grace, then cancel that wire only.
		var preempt *time.Timer
		if p == nil && len(lane.low) > 0 {
			ids := make([]uint64, 0, len(lane.low))
			for id := range lane.low {
				ids = append(ids, id)
			}
			grace := 6 * time.Second
			primary, _ := ctx.Value(primaryHTTPActivityKey{}).(*OrgHistoryActivity)
			if primary != nil {
				grace = 350 * time.Millisecond
			}
			preempt = time.AfterFunc(max(0, grace-time.Since(waitStart)), func() {
				o.mu.Lock()
				defer o.mu.Unlock()
				if lane.waiting > 0 {
					for _, id := range ids {
						if stop := lane.low[id]; stop != nil {
							o.metrics.foregroundYields++
							if primary != nil {
								o.decisionLocked("primary_preemptions")
							} else {
								o.decisionLocked("regular_preemptions")
							}
							stop(ErrFiniteProviderYield)
						}
					}
				}
			})
		}
		o.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
		}
		if preempt != nil {
			preempt.Stop()
		}
		o.mu.Lock()
		if p != nil {
			d := time.Since(waited)
			if bit == 2 {
				if blockedByFinite {
					o.metrics.graphSlotWait += d
				} else {
					o.metrics.graphForegroundWait += d
				}
			} else {
				if blockedByFinite {
					o.metrics.coreSlotWait += d
				} else {
					o.metrics.coreForegroundWait += d
				}
			}
		}
	}
}
func chargeFiniteProvider(req *http.Request, token, resource string, cost int) (*http.Request, error) {
	ctx := req.Context()
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	if o == nil || o.retired.Load() || resource != "core" && resource != "graphql" {
		return req, nil
	}
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if cost > 0 && p != nil && p.probeOnly {
		probe, _ := ctx.Value(graphQLQuotaProbeKey{}).(bool)
		if !probe || resource != "graphql" {
			return nil, ErrFiniteProviderUnavailable
		}
	}
	if p != nil && !p.allowed() {
		return nil, ErrFiniteProviderUnavailable
	}
	estimate, _ := ctx.Value(graphQLRequestEstimateKey{}).(int)
	if resource == "graphql" {
		cost = max(cost, estimate)
	}
	now := time.Now()
	who := sha256.Sum256([]byte(token))
	o.mu.Lock()
	defer o.mu.Unlock()
	o.prune(now)
	if now.Before(o.notBefore) {
		return nil, &finiteProviderRetry{until: o.notBefore}
	}
	if p != nil && p.scope != who {
		return nil, ErrFiniteProviderUnavailable
	}
	if cost <= 0 {
		return req, nil
	}
	if p != nil && (p.scope != who || !o.room(p, resource, cost, now)) {
		return nil, ErrFiniteProviderUnavailable
	}
	if len(o.charges) >= 16384 {
		o.charges = nil
		o.incompleteBefore = now
		if p != nil {
			return nil, ErrFiniteProviderUnavailable
		}
	}
	v := &finiteSpend{at: now, scope: who, resource: resource, cost: cost, measured: resource == "core"}

	key := finiteBalanceKey{who, resource}
	if q, ok := o.lower[key]; ok && q.ResetAt.After(now) {
		if w, known := o.verified[key]; resource == "graphql" && known && o.exactOpenings[key] != 0 && o.exactOpenings[key] == o.lowerRevisions[key] && w.ResetAt.Equal(q.ResetAt) && w.Limit == q.Limit && orgFresh(w.ObservedAt, now) {
			v.lowerRevision = o.lowerRevisions[key]
			v.lowerReset = q.ResetAt
			v.lowerLimit = q.Limit
			v.lowerDebit = min(q.Remaining, cost)
		}
		o.debitLower(key, q, cost)
	}
	o.charges = append(o.charges, v)
	return req.WithContext(context.WithValue(ctx, finiteSpendKey{}, v)), nil
}
func settleFiniteGraph(resp *http.Response, data json.RawMessage) {
	if resp == nil || resp.Request == nil {
		return
	}
	ctx := resp.Request.Context()
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	v, _ := ctx.Value(finiteSpendKey{}).(*finiteSpend)
	if o == nil || v == nil || v.resource != "graphql" {
		return
	}
	fields := orgQuotaFields(data)
	cost, measured := orgQuotaNumber(fields, "cost")
	if !measured {
		return
	}
	o.mu.Lock()
	key := finiteBalanceKey{v.scope, "graphql"}
	previous := o.lower[key]
	revision := o.lowerRevisions[key]
	if cost > v.cost {
		if q, ok := o.lower[finiteBalanceKey{v.scope, "graphql"}]; ok {
			o.debitLower(key, q, cost-v.cost)
		}
	}
	var remaining, limit int
	var reset time.Time
	if resp.StatusCode == http.StatusOK && json.Unmarshal(fields["remaining"], &remaining) == nil && json.Unmarshal(fields["limit"], &limit) == nil && json.Unmarshal(fields["resetAt"], &reset) == nil {
		q := RateLimitSnapshot{Resource: "graphql", Limit: limit, Remaining: remaining, ResetAt: reset}
		now := time.Now()
		o.observeLower(v.scope, q, now)
		sealed := o.seal(resp, v.scope, q)
		_, gotRemaining := orgQuotaNumber(fields, "remaining")
		_, gotLimit := orgQuotaNumber(fields, "limit")
		exact := sealed && gotRemaining && gotLimit && cost <= limit
		if exact {
			if o.exactOpenings == nil {
				o.exactOpenings = map[finiteBalanceKey]uint64{}
			}
			o.exactOpenings[key] = o.lowerRevisions[key]
		}
		if exact && !v.measured && cost < v.cost && !o.retired.Load() && now.Before(v.lowerReset) &&
			v.lowerLimit == q.Limit && v.lowerReset.Equal(q.ResetAt) && v.lowerRevision != 0 {
			held := v.cost - cost
			if o.decisions == nil {
				o.decisions = map[string]int64{}
			}
			o.decisions["verified_graph_estimate_excess"] += int64(held)
			// Later local charges are already included in previous.Remaining.
			// Never refund across an intervening provider observation, even
			// when its newer report used the same account and reset time.
			if revision == v.lowerRevision && previous.ResetAt.Equal(q.ResetAt) && previous.Limit == q.Limit {
				guard := o.lower[key]
				room := min(q.Remaining, previous.Remaining+max(0, v.lowerDebit-cost))
				if room > guard.Remaining && guard.ResetAt.Equal(q.ResetAt) && guard.Limit == q.Limit {
					returned := room - guard.Remaining
					o.decisions["returned_graph_estimate_points"] += int64(returned)
					if o.lastGraphRelease == nil {
						o.lastGraphRelease = map[finiteBalanceKey]finiteGraphRelease{}
					}
					o.lastGraphRelease[key] = finiteGraphRelease{Dispatched: v.at, Settled: now, ResetAt: q.ResetAt, Limit: q.Limit, Estimate: v.cost, OriginalDebit: v.lowerDebit, ActualCost: cost, ProviderRemaining: q.Remaining, LowerBefore: guard.Remaining, Returned: returned, LowerAfter: room}
					guard.Remaining = room
					o.lower[key] = guard
				}
			}
			v.cost = cost
		}
	}
	v.cost = max(v.cost, cost)
	v.ended = time.Now()
	v.measured = true
	o.signal()
	o.mu.Unlock()
}
func noteFiniteProviderStop(ctx context.Context, e error) {
	if e == nil {
		return
	}
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	if o == nil || o.retired.Load() {
		return
	}
	now := time.Now()
	at := OrgProviderRetryAt(e, now)
	if !at.After(now) {
		return
	}
	o.mu.Lock()
	if !at.After(o.notBefore) {
		o.mu.Unlock()
		return
	}
	o.notBefore = at
	for _, lane := range []*finiteResource{&o.core, &o.graph} {
		for _, stop := range lane.low {
			stop(&finiteProviderRetry{until: at})
		}
	}
	o.signal()
	o.mu.Unlock()
	if o.onThrottle != nil {
		o.onThrottle(at)
	}
}

// FreshPermit is the finite lane's independent quota observation. Its single
// GraphQL quota probe follows a matched REST preflight; it cannot authorize
// content until a real GraphQL balance is available for the same credential.
func (o *OrgFiniteProvider) FreshPermit(ctx context.Context, c *Client, allowed func() bool) (context.Context, bool, error) {
	if ctx.Err() != nil || !allowed() || c == nil || !c.orgExpansion || c.tokenProvider == nil {
		return ctx, false, nil
	}
	token, e := c.requestToken(ctx)
	if e != nil {
		return ctx, false, e
	}
	who := sha256.Sum256([]byte(token))
	start := time.Now()
	if ready := o.verifiedPermit(c, who, allowed, start); ready != nil {
		return context.WithValue(ctx, finitePermitKey{}, ready), true, nil
	}
	o.mu.Lock()
	if start.Sub(o.lastProbe) < 3*time.Second {
		o.mu.Unlock()
		return ctx, false, nil
	}
	o.lastProbe = start
	o.mu.Unlock()
	p := &finitePermit{reserve: c.reserve.reserve, extra: c.reserve.orgConcurrentSiblings, scope: who, from: start, until: start.Add(20 * time.Second), allowed: allowed}
	initial := context.WithValue(ctx, finitePermitKey{}, p)
	probe := *c
	probe.tokenProvider = func(call context.Context) (string, error) {
		v, e := c.requestToken(call)
		if e != nil {
			return "", e
		}
		if sha256.Sum256([]byte(v)) != who {
			return "", ErrFiniteProviderUnavailable
		}
		return v, nil
	}
	var restReceipt, graphReceipt, sharedGraphReceipt orgPinnedProbe
	coreCtx := context.WithValue(initial, finiteCoreProbeKey{}, &restReceipt)
	snapshots, selected, e := probe.getRateLimits(coreCtx, nil, nil)
	if e != nil {
		return ctx, false, e
	}
	if selected != token {
		return ctx, false, ErrFiniteProviderUnavailable
	}
	var core, graphql RateLimitSnapshot
	for _, q := range snapshots {
		if q.Resource == "core" {
			core = q
		}
		if q.Resource == "graphql" {
			graphql = q
		}
	}
	if restReceipt.scope != who || restReceipt.window.Limit != core.Limit || restReceipt.window.Remaining != core.Remaining || !restReceipt.window.ResetAt.Equal(core.ResetAt) || !orgFresh(restReceipt.window.ObservedAt, time.Now()) {
		o.decision("unaccepted_core_probe")
		return ctx, false, nil
	}
	p.from = restReceipt.window.ObservedAt
	p.until = earlier(p.until, earlier(core.ResetAt, restReceipt.window.ObservedAt.Add(orgQuotaFreshness)))
	o.mu.Lock()
	o.rememberVerified(who, "core", restReceipt.window)
	o.mu.Unlock()
	coreRoom, _, ok := c.reserve.orgSpend(core, start)
	if !ok || coreRoom < 128 {
		o.decision("insufficient_core")
		return ctx, false, nil
	}
	gqlRoom, _, ok := c.reserve.orgSpend(graphql, start)
	if !ok || gqlRoom < 128 {
		// REST's GraphQL counter can differ from its actual GraphQL budget.
		// A recent, authenticated GraphQL observation can pay for one new
		// quota-only probe; neither observation authorizes content here.
		o.mu.Lock()
		v := o.verified[finiteBalanceKey{who, "graphql"}]
		o.mu.Unlock()
		if !orgFresh(v.ObservedAt, time.Now()) {
			o.decision("no_graph_probe_budget")
			return ctx, false, nil
		}
		actual := RateLimitSnapshot{Resource: "graphql", Limit: v.Limit, Remaining: v.Remaining, ResetAt: v.ResetAt}
		gqlRoom, _, ok = c.reserve.orgSpend(actual, time.Now())
		if !ok || gqlRoom < 128 {
			o.decision("insufficient_graph")
			return ctx, false, nil
		}
		p.graphAt = v.ObservedAt
		p.until = earlier(p.until, earlier(v.ResetAt, v.ObservedAt.Add(orgQuotaFreshness)))
	}
	// Only one quota-only operation uses this preliminary observation.
	p.core = coreRoom
	p.graph = gqlRoom
	if p.graphAt.IsZero() {
		p.until = earlier(p.until, graphql.ResetAt)
	}
	if !p.until.After(time.Now()) {
		return ctx, false, nil
	}
	tentative, cancelProbe := context.WithDeadline(initial, p.until)
	defer cancelProbe()
	p.probeOnly = true
	effective, observed, e := probe.AnalyticsRateLimit(context.WithValue(context.WithValue(tentative, finiteSharedGraphProbeKey{}, &sharedGraphReceipt), orgProbeCaptureKey{}, &graphReceipt))
	if e != nil {
		return ctx, false, e
	}
	if sharedGraphReceipt.scope != who || sharedGraphReceipt.window.Limit != observed.Limit || sharedGraphReceipt.window.Remaining != observed.Remaining || !sharedGraphReceipt.window.ResetAt.Equal(observed.ResetAt) || graphReceipt.scope != who || graphReceipt.window.Limit != observed.Limit || graphReceipt.window.Remaining != observed.Remaining || !graphReceipt.window.ResetAt.Equal(observed.ResetAt) || !orgFresh(graphReceipt.window.ObservedAt, time.Now()) {
		o.decision("unaccepted_graph_probe")
		return ctx, false, nil
	}
	graphAt := earlier(sharedGraphReceipt.window.ObservedAt, graphReceipt.window.ObservedAt)
	from := earlier(restReceipt.window.ObservedAt, graphAt)
	actual, _, ok := c.reserve.orgSpend(observed, time.Now())
	if !ok {
		return ctx, false, nil
	}
	if effective.Remaining < observed.Remaining {
		observed.Remaining = effective.Remaining
		actual, _, ok = c.reserve.orgSpend(observed, time.Now())
		if !ok {
			return ctx, false, nil
		}
	}
	if actual < 128 {
		return ctx, false, nil
	}
	end := earlier(earlier(core.ResetAt, observed.ResetAt), from.Add(orgQuotaFreshness))
	if time.Until(end) < 12*time.Second {
		return ctx, false, nil
	}
	ready := &finitePermit{reserve: c.reserve.reserve, extra: c.reserve.orgConcurrentSiblings, scope: who, from: from, coreAt: restReceipt.window.ObservedAt, graphAt: graphAt, until: end, core: coreRoom, graph: actual, allowed: allowed}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.prune(time.Now())
	if !o.room(ready, "core", 32, time.Now()) || !o.room(ready, "graphql", 32, time.Now()) {
		o.decisionLocked("shared_spend")
		return ctx, false, nil
	}
	o.rememberFiniteRoom(ready)
	return context.WithValue(ctx, finitePermitKey{}, ready), true, nil
}

func finishFiniteResponse(req *http.Request) {
	if req == nil {
		return
	}
	ctx := req.Context()
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	v, _ := ctx.Value(finiteSpendKey{}).(*finiteSpend)
	if o != nil && v != nil {
		o.mu.Lock()
		v.ended = time.Now()
		o.signal()
		o.mu.Unlock()
	}
}

func IsFiniteProviderCooldown(e error) bool {
	var retry *finiteProviderRetry
	return errors.As(e, &retry)
}

func (o *OrgFiniteProvider) Retire() {
	o.retired.Store(true)
	o.pagesMu.Lock()
	o.pages = nil
	o.pageEpochs = nil
	o.pagesMu.Unlock()
}

type finiteCoreProbeKey struct{}

// Carry the same admitted permit back to the source owner's cancellation
// context. Acquiring payloads has a shorter local deadline than settling
// already-complete data. This never creates or renews provider authority.
func (o *OrgFiniteProvider) FiniteSettlementContext(owner, admitted context.Context) (context.Context, bool) {
	provider, _ := owner.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	observed, _ := admitted.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	p, _ := admitted.Value(finitePermitKey{}).(*finitePermit)
	parentRepo, parentOrg, parentPinned := OrgHistoryPin(owner)
	probeRepo, probeOrg, probePinned := OrgHistoryPin(admitted)
	if !parentPinned || !probePinned || !parentRepo.valid() || parentRepo != probeRepo || parentOrg <= 0 || parentOrg != probeOrg {
		return owner, false
	}
	if o == nil || provider != o || observed != o || o.retired.Load() || owner.Err() != nil || admitted.Err() != nil || p == nil || p.probeOnly || p.allowed == nil || !p.allowed() || !time.Now().Before(p.until) {
		return owner, false
	}
	owner = context.WithValue(owner, finitePermitKey{}, p)
	if offer, _ := admitted.Value(finitePreparationOfferKey{}).(*OrgFinitePreparationOffer); offer != nil {
		owner = context.WithValue(owner, finitePreparationOfferKey{}, offer)
	}
	return owner, true
}

func FiniteReservationDeadline(ctx context.Context) (time.Time, bool) {
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if p == nil || p.probeOnly {
		return time.Time{}, false
	}
	return p.until, true
}
func FiniteReservationAllowed(ctx context.Context) bool {
	return FiniteParentReservationAllowed(ctx, 0, false)
}

// A PR reservation also needs one authenticated backing request per parent.
// Each later wire operation still checks its own actual provider balance.
func FiniteParentReservationAllowed(ctx context.Context, parents int, pullRequests bool) bool {
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if o == nil || p == nil || p.probeOnly || time.Until(p.until) < 4*time.Second {
		return false
	}
	// The source grant is held by actorCommit while this pure budget check
	// runs in its native reservation transaction.
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	core, graph := finiteParentCosts(parents, pullRequests)
	return o.room(p, "core", core, now) && o.room(p, "graphql", graph, now)
}

func finiteParentCosts(parents int, pullRequests bool) (int, int) {
	core := 4
	if pullRequests {
		core += parents
	}
	graph := 4
	if parents > 0 {
		// The expansion client preflights each of the standalone quota read,
		// exact parent query and final version check. Child pages remain metered.
		graph = (1 + 1) + (1 + historyParentGraphEstimate) + (1 + 1)
	}
	return core, graph
}
