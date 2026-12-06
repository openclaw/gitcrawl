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
