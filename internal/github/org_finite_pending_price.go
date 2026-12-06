package github

import (
	"context"
	"errors"
	"time"
)

type pendingFinitePrice struct {
	cause        error
	parents      int
	pullRequests bool
	preparedPage bool
}

func (e *pendingFinitePrice) Error() string { return e.cause.Error() }
func (e *pendingFinitePrice) Unwrap() error { return e.cause }
func IsPendingFinitePrice(err error) bool   { var p *pendingFinitePrice; return errors.As(err, &p) }

// Distinguish a real, still-running same-account GraphQL operation from
// permanently missing cost, another account, low balances or a provider stop.
func (o *OrgFiniteProvider) pendingGraphPriceLocked(p *finitePermit, core, graph int, now time.Time) bool {
	if o.retired.Load() || !o.room(p, "core", core, now) {
		return false
	}
	from := p.graphAt
	if from.IsZero() {
		from = p.from
	}
	room := p.graph
	running := false
	for _, v := range o.charges {
		if v.resource != "graphql" || v.at.Before(from) && !v.ended.IsZero() && !v.ended.After(from) {
			continue
		}
		if v.scope != p.scope {
			return false
		}
		if !v.measured {
			if !v.ended.IsZero() {
				return false
			}
			running = true
		}
		// This test can only allow waiting. The real returned cost, which
		// can exceed the dispatch estimate, remains mandatory for admission.
		room -= v.cost
	}
	if q, ok := o.lower[finiteBalanceKey{p.scope, "graphql"}]; ok && q.ResetAt.After(now) {
		room = min(room, q.Remaining-max(p.reserve, (q.Limit+1)/2)-p.extra)
	}
	return running && room >= graph
}

func pendingPriceInputs(ctx context.Context, now time.Time) (*OrgFiniteProvider, *finitePermit, time.Time, bool) {
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if o == nil || p == nil || p.probeOnly || ctx.Err() != nil {
		return nil, nil, time.Time{}, false
	}
	deadline := p.until.Add(-4 * time.Second)
	extra, _ := ctx.Value(finitePreparationOfferKey{}).(*OrgFinitePreparationOffer)
	if extra != nil {
		if extra.owner != o || extra.scope != p.scope {
			return nil, nil, time.Time{}, false
		}
		deadline = earlier(extra.until, p.until).Add(-18 * time.Second)
	}
	if d, ok := ctx.Deadline(); ok {
		deadline = earlier(deadline, d)
	}
	return o, p, deadline, deadline.After(now)
}

// The actual reservation predicate and its reason share one ledger snapshot.
// A worker must never wait for a price when an independent offer, account,
// resource, lower-balance or authorization constraint already refuses it.
func (o *OrgFiniteProvider) reservationPriceLocked(ctx context.Context, p *finitePermit, parents int, pullRequests bool, now time.Time) error {
	core, graph := finiteParentCosts(parents, pullRequests)
	cause := ErrFiniteProviderUnavailable
	var planning *finitePermit
	if offer, _ := ctx.Value(finitePreparationOfferKey{}).(*OrgFinitePreparationOffer); offer != nil {
		cause = ErrFiniteExtraDeferred
		planning = o.planningWindow
		if offer.owner != o || offer.scope != p.scope || offer.until.Sub(now) < 18*time.Second || planning == nil || planning.scope != offer.scope || !o.extraNonPriceRoomLocked(p, offer.total, now) || !o.extraNonPriceRoomLocked(planning, offer.total, now) {
			return cause
		}
		core = max(core, 128)
		graph = max(graph, 128)
	}
	switch {
	case now.Before(o.notBefore):
		return &finiteProviderRetry{until: o.notBefore}
	case o.retired.Load() || p.probeOnly || p.until.Sub(now) < 4*time.Second:
		return cause
	}
	pending := false
	for _, window := range []*finitePermit{p, planning} {
		if window == nil {
			continue
		}
		if o.room(window, "core", core, now) && o.room(window, "graphql", graph, now) {
			continue
		}
		if !o.pendingGraphPriceLocked(window, core, graph, now) {
			return cause
		}
		pending = true
	}
	if pending {
		return &pendingFinitePrice{cause: cause, parents: parents, pullRequests: pullRequests}
	}
	return nil
}

func FiniteReservationDecision(ctx context.Context, parents int, pullRequests bool) error {
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if o == nil || p == nil {
		return ErrFiniteProviderUnavailable
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if now := time.Now(); now.Before(o.notBefore) {
		return &finiteProviderRetry{until: o.notBefore}
	}
	return o.reservationPriceLocked(ctx, p, parents, pullRequests, time.Now())
}

// The optional offer admits new remote work. A fetched and reconfirmed
// page uses the original four-unit publication check on its admitted permit.
// This private context is used only for reading the account ledger.
func finitePagePriceContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, finitePreparationOfferKey{}, (*OrgFinitePreparationOffer)(nil))
}

func FinitePageSettlementDecision(ctx context.Context) error {
	decision := FiniteReservationDecision(finitePagePriceContext(ctx), 0, false)
	if pending, ok := decision.(*pendingFinitePrice); ok {
		pending.preparedPage = true
	}
	return decision
}

// A true result asks the caller to rerun its normal source transaction.
// Waiting never authorizes a dispatch, changes a charge, or creates a permit.
func AwaitPendingFinitePrice(ctx context.Context, err error) (bool, error) {
	var refused *pendingFinitePrice
	if !errors.As(err, &refused) {
		return false, nil
	}
	if refused.preparedPage {
		ctx = finitePagePriceContext(ctx)
	}
	o, p, deadline, ok := pendingPriceInputs(ctx, time.Now())
	if !ok {
		return false, ctx.Err()
	}
	wait, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	observed := false
	for {
		if wait.Err() != nil {
			return false, ctx.Err()
		}
		authorized := p.allowed != nil && p.allowed()
		now := time.Now()
		o.mu.Lock()
		if now.Before(o.notBefore) {
			at := o.notBefore
			o.mu.Unlock()
			return false, &finiteProviderRetry{until: at}
		}
		if !authorized || o.retired.Load() {
			o.mu.Unlock()
			return false, ErrFiniteProviderUnavailable
		}
		if wait.Err() != nil {
			o.mu.Unlock()
			return false, ctx.Err()
		}
		decision := o.reservationPriceLocked(ctx, p, refused.parents, refused.pullRequests, now)
		pending := IsPendingFinitePrice(decision)
		if pending && !observed {
			o.decisionLocked("awaited_inflight_graph_price")
			observed = true
		}
		wake := o.changed
		o.mu.Unlock()
		if decision == nil {
			return true, nil
		}
		if !pending {
			return false, decision
		}
		select {
		case <-wait.Done():
			return false, ctx.Err()
		case <-wake:
		}
	}
}
