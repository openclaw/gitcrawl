package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestFiniteReservationWaitsForActualSameAccountGraphCostWithoutCharging(t *testing.T) {
	for _, mode := range []string{"priced", "too-expensive", "missing-cost", "foreign", "cooldown", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, coord := WithOrgFiniteProvider(t.Context(), nil)
			ctx, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			token := "fixture"
			scope := sha256.Sum256([]byte(token))
			now := time.Now()
			p := &finitePermit{scope: scope, from: now.Add(-time.Second), until: now.Add(time.Minute), core: 500, graph: 500, allowed: func() bool { return true }}
			funded := context.WithValue(ctx, finitePermitKey{}, p)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/graphql", nil)
			if mode == "foreign" {
				token = "different"
			}
			charged, err := chargeFiniteProvider(req, token, "graphql", 16)
			if err != nil {
				t.Fatal(err)
			}
			cause := FiniteReservationDecision(funded, 16, true)
			if mode == "foreign" {
				if IsPendingFinitePrice(cause) {
					t.Fatal("different credential admitted as own pending operation")
				}
				return
			}
			if !IsPendingFinitePrice(cause) || !errors.Is(cause, ErrFiniteProviderUnavailable) {
				t.Fatal(cause)
			}
			type result struct {
				again bool
				e     error
			}
			done := make(chan result, 1)
			go func() { r, e := AwaitPendingFinitePrice(funded, cause); done <- result{r, e} }()
			select {
			case <-done:
				t.Fatal("accepted an unpriced request")
			case <-time.After(10 * time.Millisecond):
			}
			switch mode {
			case "priced":
				settleFiniteGraph(&http.Response{Request: charged, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":19}}`))
			case "too-expensive":
				settleFiniteGraph(&http.Response{Request: charged, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":490}}`))
			case "missing-cost":
				finishFiniteResponse(charged)
			case "cooldown":
				noteFiniteProviderStop(funded, &RequestError{Status: 429, Headers: http.Header{"Retry-After": []string{"8"}}})
			case "cancel":
				stop()
			}
			got := <-done
			if (mode == "priced") != got.again {
				t.Fatal(mode, got.again, got.e)
			}
			if mode == "priced" && (!FiniteParentReservationAllowed(funded, 16, true) || got.e != nil) {
				t.Fatal("actual charge not retained", got.e)
			}
			if mode == "cooldown" && !IsFiniteProviderCooldown(got.e) {
				t.Fatal("provider stop disappeared", got.e)
			}
			if mode == "cancel" && !errors.Is(got.e, context.Canceled) {
				t.Fatal(got.e)
			}
			if len(coord.charges) != 1 {
				t.Fatal("waiting dispatched additional traffic")
			}
		})
	}
}

func TestFinitePendingPriceDoesNotOverrideOptionalVetoAndResumesAlreadyPricedWork(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	now := time.Now()
	scope := sha256.Sum256([]byte("fixture"))
	p := &finitePermit{scope: scope, from: now.Add(-time.Second), until: now.Add(time.Minute), core: 700, graph: 700, allowed: func() bool { return true }}
	o.mu.Lock()
	o.rememberFiniteRoom(p)
	o.mu.Unlock()
	offer := o.OfferAdditionalFinitePreparation(4, now)
	if offer == nil {
		t.Fatal("missing strong offer")
	}
	funded := context.WithValue(context.WithValue(ctx, finitePermitKey{}, p), finitePreparationOfferKey{}, offer)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/graphql", nil)
	charged, e := chargeFiniteProvider(req, "fixture", "graphql", 16)
	if e != nil {
		t.Fatal(e)
	}
	pending := FiniteReservationDecision(funded, 16, true)
	if !IsPendingFinitePrice(pending) {
		t.Fatal(pending)
	}
	o.mu.Lock()
	o.core.waiting++
	o.mu.Unlock()
	denied := FiniteReservationDecision(funded, 16, true)
	if IsPendingFinitePrice(denied) || !errors.Is(denied, ErrFiniteExtraDeferred) {
		t.Fatal("independent foreground veto became a price wait", denied)
	}
	o.mu.Lock()
	o.core.waiting--
	previous := o.planningWindow
	lower := *p
	lower.graph = 110
	o.planningWindow = &lower
	o.mu.Unlock()
	if denied = FiniteReservationDecision(funded, 16, true); IsPendingFinitePrice(denied) || !errors.Is(denied, ErrFiniteExtraDeferred) {
		t.Fatal("independent planning-window balance became a price wait", denied)
	}
	o.mu.Lock()
	o.planningWindow = previous
	o.mu.Unlock()
	settleFiniteGraph(&http.Response{Request: charged, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":23}}`))
	if again, e := AwaitPendingFinitePrice(funded, pending); !again || e != nil {
		t.Fatal("affordable actual cost arrived before await", again, e)
	}
	p.allowed = func() bool { return false }
	o.mu.Lock()
	o.notBefore = time.Now().Add(time.Minute)
	o.mu.Unlock()
	if again, e := AwaitPendingFinitePrice(funded, pending); again || !IsFiniteProviderCooldown(e) {
		t.Fatal("real retry hidden by pending callback", again, e)
	}
}

func TestFinitePaidPageWaitsUnderItsAdmittedOptionalPermit(t *testing.T) {
	for _, mode := range []string{"covered", "too-expensive", "withdrawn"} {
		t.Run(mode, func(t *testing.T) {
			ctx, o := WithOrgFiniteProvider(t.Context(), nil)
			ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			now := time.Now()
			token := "fixture"
			scope := sha256.Sum256([]byte(token))
			allowed := true
			p := &finitePermit{scope: scope, from: now.Add(-time.Second), until: now.Add(10 * time.Second), core: 32, graph: 32, allowed: func() bool { return allowed }}
			// This preparation was admitted earlier. Its remaining time and
			// balance both suffice for a paid page but not another preparation.
			offer := &OrgFinitePreparationOffer{owner: o, scope: scope, total: 3, until: p.until}
			funded := context.WithValue(context.WithValue(ctx, finitePermitKey{}, p), finitePreparationOfferKey{}, offer)
			if !FiniteReservationAllowed(funded) || FinitePageSettlementDecision(funded) != nil || !errors.Is(FiniteReservationDecision(funded, 0, false), ErrFiniteExtraDeferred) {
				t.Fatal("wrong funded page or new-work floor")
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/graphql", nil)
			req, e := chargeFiniteProvider(req, token, "graphql", 1)
			if e != nil {
				t.Fatal(e)
			}
			pending := FinitePageSettlementDecision(funded)
			if !IsPendingFinitePrice(pending) {
				t.Fatal("lost priced-page wait", pending)
			}
			if mode == "withdrawn" {
				allowed = false
				if again, e := AwaitPendingFinitePrice(funded, pending); again || !errors.Is(e, ErrFiniteProviderUnavailable) {
					t.Fatal("withdrawn scope waited or published", again, e)
				}
				return
			}
			done := make(chan bool, 1)
			go func() { again, e := AwaitPendingFinitePrice(funded, pending); done <- again && e == nil }()
			select {
			case <-done:
				t.Fatal("page used an unpriced or newly acquired budget")
			case <-time.After(10 * time.Millisecond):
			}
			price := json.RawMessage(`{"rateLimit":{"cost":3}}`)
			if mode == "too-expensive" {
				price = json.RawMessage(`{"rateLimit":{"cost":30}}`)
			}
			settleFiniteGraph(&http.Response{Request: req, StatusCode: 200}, price)
			if again := <-done; again != (mode == "covered") {
				t.Fatal("ignored actual source cost", again)
			}
			if mode == "covered" && (FinitePageSettlementDecision(funded) != nil || !errors.Is(FiniteReservationDecision(funded, 0, false), ErrFiniteExtraDeferred)) {
				t.Fatal("settlement renewed the optional acquisition")
			}
			if len(o.charges) != 1 || p.until != offer.until {
				t.Fatal("waiting dispatched work or extended funding")
			}
		})
	}
}

func TestFinitePendingWiderPullRequestEndsWithOnlyOrdinaryPrefixFunded(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	ctx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	now := time.Now()
	scope := sha256.Sum256([]byte("fixture"))
	p := &finitePermit{scope: scope, from: now.Add(-time.Second), until: now.Add(time.Minute), core: 500, graph: 500, allowed: func() bool { return true }}
	funded := context.WithValue(ctx, finitePermitKey{}, p)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/graphql", nil)
	charged, e := chargeFiniteProvider(req, "fixture", "graphql", 16)
	if e != nil {
		t.Fatal(e)
	}
	decision := FiniteReservationDecision(funded, 24, true)
	if !IsPendingFinitePrice(decision) {
		t.Fatal(decision)
	}
	result := make(chan error, 1)
	go func() {
		again, e := AwaitPendingFinitePrice(funded, decision)
		if again {
			e = errors.New("wider group unexpectedly funded")
		}
		result <- e
	}()
	select {
	case e := <-result:
		t.Fatal("source did not wait for price", e)
	case <-time.After(10 * time.Millisecond):
	}
	o.mu.Lock()
	o.observeLower(scope, RateLimitSnapshot{Resource: "core", Limit: 200, Remaining: 124, ResetAt: now.Add(time.Hour)}, time.Now())
	o.mu.Unlock()
	settleFiniteGraph(&http.Response{Request: charged, StatusCode: 200}, json.RawMessage(`{"rateLimit":{"cost":5}}`))
	if e := <-result; !errors.Is(e, ErrFiniteProviderUnavailable) || IsPendingFinitePrice(e) {
		t.Fatal("missing definitive returned balance", e)
	}
	if e := FiniteReservationDecision(funded, 16, true); e != nil {
		t.Fatal("ordinary prefix lost its real allowance", e)
	}
	if e := FiniteReservationDecision(funded, 24, true); !errors.Is(e, ErrFiniteProviderUnavailable) {
		t.Fatal("larger group overcommitted", e)
	}
}
