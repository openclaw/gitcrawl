package github

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
)

var ErrOrgHistoryPairUnavailable = errors.New("no independently funded repository history pair")

type orgHistoryPairGraph struct {
	turn    chan struct{}
	reserve *rateLimitReserve
}

// The ordinary owner's request mutex is held by RunOrgHistoryPair. One
// child at a time may borrow that exact rolling GraphQL reserve through
// both wire admission and settlement of actual returned cost and balance.
func (g *orgHistoryPairGraph) guarded(ctx context.Context, c *Client, run func(context.Context, *Client) error) error {
	select {
	case g.turn <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-g.turn }()
	if e := ctx.Err(); e != nil {
		return e
	}
	op := *c
	op.historyPairGraph = nil
	op.reserve = g.reserve
	return run(context.WithValue(ctx, rateLimitRequestLockKey{}, g.reserve), &op)
}

// Two distinct enrolled repository operations share the original owner's
// expansion slot. Isolate their REST readers, reserve for four simultaneous
// sibling backing requests, and serialize all variable-cost GraphQL requests
// on the group's single observed GraphQL balance. No speculative operation
// earns follow-on scheduling credit.
func (c *Client) RunOrgHistoryPair(ctx context.Context, repos [2]OrgRepository, metrics *OrgHistoryPairMetrics, run func(context.Context, *Client, OrgRepository, int) error) error {
	if !c.orgExpansion || c.orgBalance == nil || c.reserve == nil || !c.reserve.orgHalfWindow || c.tokenProvider == nil || !repos[0].valid() || !repos[1].valid() || repos[0].ID == repos[1].ID || repos[0].NodeID == repos[1].NodeID || repos[0].FullName == repos[1].FullName {
		return ErrOrgHistoryPairUnavailable
	}
	d, ok := ctx.Deadline()
	if !ok || time.Until(d) < 12*time.Second || !c.reserve.requestMu.TryLock() {
		return ErrOrgHistoryPairUnavailable
	}
	defer c.reserve.requestMu.Unlock()
	core, gql, positive, proof := c.OrgExpansionDecision(time.Now())
	if !positive || core < 128 || gql < 128 || time.Until(proof.ValidUntil) < 12*time.Second {
		return ErrOrgHistoryPairUnavailable
	}
	graph := &orgHistoryPairGraph{turn: make(chan struct{}, 1), reserve: c.reserve}
	c.DiscardOrgContent()
	wave, cancel := context.WithCancel(ctx)
	defer cancel()
	wire := &orgHistoryPairWire{last: time.Now()}
	if metrics != nil {
		defer func() {
			*metrics = wire.result()
			metrics.CoreHeadroom = core
			metrics.GraphQLHeadroom = gql
			metrics.ProofValidUntil = proof.ValidUntil
		}()
	}
	var wg sync.WaitGroup
	results := make([]error, 2)
	balances := make([][]backingQuotaObservation, 2)
	for i, r := range repos {
		wg.Add(1)
		go func() {
			defer wg.Done()
			child := *c
			h := *c.httpClient
			base := h.Transport
			if base == nil {
				base = http.DefaultTransport
			}
			h.Transport = orgHistoryPairTransport{base: base, wire: wire, repo: i}
			child.httpClient = &h
			child.orgBalance = nil
			child.historyPairGraph = graph
			child.reserve = newRateLimitReserve(c.reserve.reserve, nil)
			child.reserve.orgHalfWindow = true
			child.reserve.orgConcurrentSiblings = 4
			child.rateLimit = func(credential string, q RateLimitSnapshot) {
				balances[i] = append(balances[i], backingQuotaObservation{credential, q})
			}
			if wave.Err() != nil {
				results[i] = context.Cause(wave)
				return
			}
			e := run(WithOrgRepository(wave, r), &child, r, i)
			results[i] = e
			if e != nil {
				cancel()
			}
		}()
	}
	wg.Wait()
	publishBackingQuota(balances, func(token string, q RateLimitSnapshot) {
		if q.Resource != "graphql" {
			c.reserve.observe(q)
		}
		if c.rateLimit != nil {
			c.rateLimit(token, q)
		}
	}, time.Now())
	return orgBackingErrors(context.Cause(wave), results, time.Now())
}
