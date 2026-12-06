package github

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"
)

// This immutable account observation can fund a scheduler decision only.
// Every actual repository worker must still obtain its own permitted context.
func (o *OrgFiniteProvider) rememberFiniteRoom(p *finitePermit) {
	if old := o.planningWindow; old != nil && old.scope == p.scope && old.from.After(p.from) && old.until.After(time.Now()) {
		return
	}
	protected := *p
	protected.allowed = nil
	o.planningWindow = &protected
}

type OrgFiniteCapacity struct {
	ValidUntil        *time.Time `json:"valid_until,omitempty"`
	CoreAvailable     *int       `json:"core_available,omitempty"`
	GraphQLAvailable  *int       `json:"graphql_available,omitempty"`
	FiniteCore        int        `json:"finite_core_operations"`
	FiniteGraphQL     int        `json:"finite_graphql_operations"`
	ForegroundCore    int        `json:"foreground_core_operations"`
	ForegroundGraphQL int        `json:"foreground_graphql_operations"`
	ForegroundWaiting int        `json:"foreground_waiting"`
}

func (o *OrgFiniteProvider) finiteCapacityLocked(now time.Time) OrgFiniteCapacity {
	result := OrgFiniteCapacity{FiniteCore: len(o.core.low), FiniteGraphQL: len(o.graph.low), ForegroundCore: o.core.foreground, ForegroundGraphQL: o.graph.foreground, ForegroundWaiting: o.core.waiting + o.graph.waiting}
	p := o.planningWindow
	if p == nil || o.retired.Load() || !p.until.After(now) {
		return result
	}
	end := p.until
	result.ValidUntil = &end
	if left, valid := o.finiteAvailable(p, "core", now); valid {
		result.CoreAvailable = &left
	}
	if left, valid := o.finiteAvailable(p, "graphql", now); valid {
		result.GraphQLAvailable = &left
	}
	return result
}

func (o *OrgFiniteProvider) FiniteCapacity(now time.Time) OrgFiniteCapacity {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.finiteCapacityLocked(now)
}

// Capture the protected balances and actual wire occupancy used by this
// scheduler observation in the same ledger read. It never creates a permit.
func (o *OrgFiniteProvider) AdditionalFiniteCapacity(total int, now time.Time) (OrgFiniteCapacity, bool) {
	if o == nil {
		return OrgFiniteCapacity{}, false
	}
	if !o.mu.TryLock() {
		return OrgFiniteCapacity{}, false
	}
	defer o.mu.Unlock()
	if !o.extraRoomLocked(o.planningWindow, total, now) {
		return OrgFiniteCapacity{}, false
	}
	return o.finiteCapacityLocked(now), true
}

type OrgFinitePreparationOffer struct {
	owner *OrgFiniteProvider
	scope [32]byte
	total int
	until time.Time
}
type finitePreparationOfferKey struct{}

func (o *OrgFiniteProvider) extraNonPriceRoomLocked(p *finitePermit, total int, now time.Time) bool {
	if p == nil || total < 3 || total > 4 || o.retired.Load() || p.until.Sub(now) < 18*time.Second {
		return false
	}
	if o.core.waiting+o.graph.waiting != 0 {
		return false
	}
	coreFree := o.core.foreground == 0 && len(o.core.low) < 4
	graphFree := o.graph.foreground == 0 && len(o.graph.low) < 1
	if !coreFree && !graphFree {
		return false
	}
	return true
}
func (o *OrgFiniteProvider) extraRoomLocked(p *finitePermit, total int, now time.Time) bool {
	if !o.extraNonPriceRoomLocked(p, total, now) {
		return false
	}
	margin := 32 * 4 // Full configured capacity also covers a concurrent later base refill.
	return o.room(p, "core", margin, now) && o.room(p, "graphql", margin, now)
}
func (o *OrgFiniteProvider) OfferAdditionalFinitePreparation(total int, now time.Time) *OrgFinitePreparationOffer {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	p := o.planningWindow
	if !o.extraRoomLocked(p, total, now) {
		return nil
	}
	return &OrgFinitePreparationOffer{o, p.scope, total, p.until}
}
func (o *OrgFiniteProvider) AdditionalFinitePreparation(total int, now time.Time) bool {
	return o.OfferAdditionalFinitePreparation(total, now) != nil
}

// Pure ledger verification can run while the owner's source grant is locked.
// Its original stable repository and epoch are rechecked by the caller.
func FiniteExtraReservationAllowed(ctx context.Context, now time.Time) bool {
	offer, _ := ctx.Value(finitePreparationOfferKey{}).(*OrgFinitePreparationOffer)
	if offer == nil {
		return true
	}
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	actual, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	if o == nil || o != offer.owner || actual == nil || actual.probeOnly || actual.scope != offer.scope || offer.until.Sub(now) < 18*time.Second {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.planningWindow == nil || o.planningWindow.scope != offer.scope {
		return false
	}
	return o.extraRoomLocked(actual, offer.total, now) && o.extraRoomLocked(o.planningWindow, offer.total, now)
}

var ErrFiniteExtraDeferred = errors.New("optional preparation no longer has its whole-set source budget")

// Fund optional work only from the already authenticated offered window.
// No REST or GraphQL quota probe is dispatched on behalf of a refused offer.
func (p *OrgFinitePreparationOffer) Admit(ctx context.Context, c *Client, allowed func() bool) (context.Context, bool, error) {
	if p == nil || ctx.Err() != nil || c == nil || !c.orgExpansion || c.reserve == nil || c.tokenProvider == nil || allowed == nil || !allowed() {
		return ctx, false, nil
	}
	token, err := c.requestToken(ctx)
	if err != nil {
		return ctx, false, err
	}
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	if o == nil || o != p.owner || sha256.Sum256([]byte(token)) != p.scope {
		return ctx, false, nil
	}
	now := time.Now()
	o.mu.Lock()
	defer o.mu.Unlock()
	actual := o.planningWindow
	if p.until.Sub(now) < 18*time.Second || actual == nil || actual.scope != p.scope || actual.reserve < c.reserve.reserve || actual.extra < c.reserve.orgConcurrentSiblings || !o.extraRoomLocked(actual, p.total, now) {
		return ctx, false, nil
	}
	bound := *actual
	bound.until = earlier(actual.until, p.until)
	bound.allowed = allowed
	return context.WithValue(context.WithValue(ctx, finitePermitKey{}, &bound), finitePreparationOfferKey{}, p), true, nil
}
