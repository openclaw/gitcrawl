package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestFiniteExtraPreparationsRequireWholeSharedBudgetAndRealResourceRoom(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	now := time.Now()
	scope := sha256.Sum256([]byte("fixture"))
	p := &finitePermit{scope: scope, from: now.Add(-time.Second), until: now.Add(time.Minute), core: 512, graph: 512, allowed: func() bool { return true }}
	if o.AdditionalFinitePreparation(3, now) {
		t.Fatal("no actual window")
	}
	o.mu.Lock()
	o.rememberFiniteRoom(p)
	o.mu.Unlock()
	if !o.AdditionalFinitePreparation(4, now) || o.AdditionalFinitePreparation(5, now) {
		t.Fatal("worker limit or spare budget")
	}
	q, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/graphql", nil)
	charged, err := chargeFiniteProvider(q, "fixture", "graphql", 16)
	if err != nil {
		t.Fatal(err)
	}
	if o.AdditionalFinitePreparation(3, now) || o.FiniteCapacity(now).GraphQLAvailable != nil {
		t.Fatal("unpriced graph permitted additional workers")
	}
	settleFiniteGraph(&http.Response{Request: charged, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":19}}`))
	if !o.AdditionalFinitePreparation(3, now) {
		t.Fatal("actual measured graph cost did not restore budget")
	}
	o.mu.Lock()
	o.core.waiting++
	o.mu.Unlock()
	if o.AdditionalFinitePreparation(3, now) {
		t.Fatal("queued foreground request bypassed")
	}
	o.mu.Lock()
	o.core.waiting--
	o.observeLower(scope, RateLimitSnapshot{Resource: "core", Limit: 20000, Remaining: 10100, ResetAt: now.Add(time.Hour)}, now)
	o.mu.Unlock()
	if o.AdditionalFinitePreparation(3, now) || o.AdditionalFinitePreparation(4, now) {
		t.Fatal("whole active set margin ignored")
	}
	if o.AdditionalFinitePreparation(3, now.Add(46*time.Second)) {
		t.Fatal("short verified window reused")
	}
	o.Retire()
	if o.AdditionalFinitePreparation(3, now) {
		t.Fatal("retired route admitted")
	}
}

func TestFiniteWireRecordsIndependentCoreGraphOccupancyAndQueueWait(t *testing.T) {
	root, o := WithOrgFiniteProvider(t.Context(), nil)
	ctx, stop := context.WithTimeout(root, time.Second)
	defer stop()
	p := &finitePermit{from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), allowed: func() bool { return true }}
	low := context.WithValue(ctx, finitePermitKey{}, p)
	a, release, err := enterFiniteProvider(low, "graphql")
	if err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { _, done, e := enterFiniteProvider(low, "graphql"); done(); wait <- e }()
	req, _ := http.NewRequestWithContext(a, "POST", "https://api.github.com/graphql", nil)
	wire := observeFiniteWire(req)
	core, _ := http.NewRequestWithContext(ctx, "GET", "https://api.github.com/repos/fixture/repo/issues/3", nil)
	regular := observeFiniteWire(core)
	wire.mark(1, true)
	regular.mark(1, true)
	time.Sleep(15 * time.Millisecond)
	wire.mark(-1, false)
	regular.mark(-1, false)
	release()
	if err = <-wait; err != nil {
		t.Fatal(err)
	}
	m := o.Metrics()
	if m["finite_graphql_slot_wait_worker_ms"] < 2 || m["all_native_http_ms"] < 2 || m["all_native_core_http_ms"] < 2 || m["all_native_graphql_http_ms"] < 2 || m["finite_graphql_http_ms"] < 2 || m["finite_core_http_ms"] != 0 || m["primary_http_overlap_ms"] != 0 {
		t.Fatal(m)
	}
}

func TestFiniteAdditionalOfferRevalidatesActualScopeCapacityAndPositiveResource(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	now := time.Now()
	scope := sha256.Sum256([]byte("fixture"))
	funded := &finitePermit{scope: scope, from: now.Add(-time.Second), until: now.Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	o.mu.Lock()
	o.rememberFiniteRoom(funded)
	o.mu.Unlock()
	offer := o.OfferAdditionalFinitePreparation(4, now)
	if offer == nil {
		t.Fatal("missing source room")
	}
	issuer := func(token string) *Client {
		return New(Options{TokenProvider: func(context.Context) (string, error) { return token, nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(*http.Request) (*http.Response, error) {
			t.Fatal("optional offer sent a funding probe")
			return nil, context.Canceled
		})}}).OrgExpansionClient()
	}
	client := issuer("fixture")
	funded.reserve = client.reserve.reserve
	o.mu.Lock()
	o.rememberFiniteRoom(funded)
	o.mu.Unlock()
	if _, ok, _ := offer.Admit(ctx, issuer("different"), func() bool { return true }); ok {
		t.Fatal("substitute credential reused original plan")
	}
	small := *funded
	small.graph = 110
	o.mu.Lock()
	o.rememberFiniteRoom(&small)
	o.mu.Unlock()
	if _, ok, _ := offer.Admit(ctx, client, func() bool { return true }); ok {
		t.Fatal("base margin authorized an optional worker")
	}
	o.mu.Lock()
	o.rememberFiniteRoom(funded)
	o.mu.Unlock()
	actual := context.WithValue(ctx, finitePermitKey{}, funded)
	bound, ok, e := offer.Admit(ctx, client, func() bool { return true })
	if e != nil || !ok {
		t.Fatal("exact offered scope failed", e)
	}
	o.mu.Lock()
	o.core.foreground = 1
	o.graph.low[23] = func(error) {}
	o.mu.Unlock()
	if FiniteExtraReservationAllowed(bound, now) || o.AdditionalFinitePreparation(4, now) {
		t.Fatal("all relevant resources were blocked")
	}
	o.mu.Lock()
	delete(o.graph.low, 23)
	o.core.foreground = 0
	o.rememberVerified(scope, "core", OrgQuotaWindow{20000, 10040, now.Add(time.Hour), now})
	o.mu.Unlock()
	room := o.FiniteCapacity(now)
	if room.CoreAvailable == nil || *room.CoreAvailable > 40 || FiniteExtraReservationAllowed(bound, now) || o.AdditionalFinitePreparation(3, now) {
		t.Fatal("new authenticated low probe did not bind planner", room)
	}
	if !FiniteExtraReservationAllowed(actual, now) {
		t.Fatal("base admission acquired an optional margin")
	}
}
