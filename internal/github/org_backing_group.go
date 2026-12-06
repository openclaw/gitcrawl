package github

import (
	"context"
	"errors"
	"sync"
	"time"
)

var errOrgBackingShortWindow = errors.New("remaining source window calls for serial backing requests")

type OrgBackingMember struct {
	Number int
	NodeID string
}

// Fetch exactly this admitted PR group. Every slot uses the existing native
// REST method, with a new real per-request quota probe, matching credential,
// and full response validation. The ordinary source request mutex excludes
// unrelated dispatches sharing its guard while the small group is in flight.
// Each isolated slot reserves margin for every sibling response that GitHub
// may not have reflected yet. Slots never publish scheduling headroom.
func (c *Client) GetOrgBackingIssueGroup(ctx context.Context, owner, repo string, members []OrgBackingMember) ([]map[string]any, error) {
	if !c.orgExpansion || c.reserve == nil || !c.reserve.orgHalfWindow || c.tokenProvider == nil || len(members) < 1 || len(members) > 25 {
		return nil, errors.New("scoped funded GitHub backing issue group required")
	}
	r, ok := orgRepository(ctx)
	if !ok || !r.valid() || r.FullName != owner+"/"+repo {
		return nil, errOrgIdentity
	}
	seen := make(map[int]bool, len(members))
	for _, member := range members {
		n := member.Number
		if n < 1 || seen[n] || !orgNodeID.MatchString(member.NodeID) {
			return nil, errOrgIdentity
		}
		seen[n] = true
	}
	out := make([]map[string]any, len(members))
	for start := 0; start < len(members); start += 4 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		group := members[start:min(start+4, len(members))]
		err := c.backingIssueWave(ctx, owner, repo, group, out[start:start+len(group)])
		for retryFiniteRead(ctx, err) {
			err = c.backingIssueWave(ctx, owner, repo, group, out[start:start+len(group)])
		}
		if errors.Is(err, errOrgBackingShortWindow) {
			if err = c.backingIssueSerial(ctx, owner, repo, members[start:], out[start:]); err != nil {
				return nil, err
			}
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
func (c *Client) backingIssueWave(ctx context.Context, owner, repo string, members []OrgBackingMember, out []map[string]any) error {
	return c.backingIssueWaveOnFailure(ctx, owner, repo, members, out, nil)
}
func (c *Client) backingIssueWaveOnFailure(ctx context.Context, owner, repo string, members []OrgBackingMember, out []map[string]any, onFailure func(error)) error {
	c.reserve.requestMu.Lock()
	defer c.reserve.requestMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) < 6*time.Second {
		return errOrgBackingShortWindow
	}
	wave, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	failures := make([]error, len(members))
	observations := make([][]backingQuotaObservation, len(members))
	var wg sync.WaitGroup
	for i, member := range members {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if wave.Err() != nil {
				return
			}
			child := *c
			child.reserve = newRateLimitReserve(c.reserve.reserve, nil)
			child.reserve.orgHalfWindow = true
			child.reserve.orgConcurrentSiblings = c.reserve.orgConcurrentSiblings + len(members) - 1
			child.orgBalance = nil
			if c.rateLimit != nil {
				child.rateLimit = func(token string, q RateLimitSnapshot) {
					observations[i] = append(observations[i], backingQuotaObservation{token, q})
				}
			}
			result, err := child.GetOrgBackingIssue(wave, owner, repo, member.Number, nil)
			// Regular group admission requires the GraphQL node up front.
			// A speculative group returns its REST identity to the in-memory
			// join, which requires the same node and provider timestamp.
			if err == nil && member.NodeID != "" && result["node_id"] != member.NodeID {
				err = backingAssertion(member.Number, "graphql_rest_parent_node")
			}
			if err != nil {
				failures[i] = err
				if onFailure != nil {
					onFailure(err)
				}
				cancel(err)
				return
			}
			out[i] = result
		}()
	}
	wg.Wait()
	publishBackingQuota(observations, c.rateLimit, time.Now())
	// Concurrent faults must preserve identity withdrawals and the longest
	// provider retry, even if another request happened to fail first.
	return orgBackingErrors(context.Cause(wave), failures, time.Now())
}

func orgBackingErrors(cause error, failures []error, now time.Time) error {
	var latest time.Time
	var longest error
	for _, err := range failures {
		if err != nil {
			if at := OrgRetryAt(err, now); at.After(latest) {
				latest = at
				longest = err
			}
		}
	}
	return errors.Join(append([]error{longest, cause}, failures...)...)
}

type backingQuotaObservation struct {
	token    string
	snapshot RateLimitSnapshot
}

// The compatibility cache is source-owned and receives synchronous raw balances.
// Publish each observed account/host/resource once after the wave. A slow older
// response cannot overwrite a lower remaining value from a sibling.
func publishBackingQuota(rows [][]backingQuotaObservation, observe RateLimitObserver, now time.Time) {
	if observe == nil {
		return
	}
	type key struct{ token, host, resource string }
	values := map[key]RateLimitSnapshot{}
	var order []key
	for _, slot := range rows {
		for _, entry := range slot {
			q := entry.snapshot
			k := key{entry.token, q.Host, q.Resource}
			if entry.token == "" || q.Resource == "" || q.Host == "" || q.Limit <= 0 || q.Remaining < 0 || q.Remaining > q.Limit || !q.ResetAt.After(now) {
				continue
			}
			old, exists := values[k]
			if !exists {
				order = append(order, k)
			}
			if !exists || q.Remaining < old.Remaining || q.Remaining == old.Remaining && q.ResetAt.After(old.ResetAt) {
				values[k] = q
			}
		}
	}
	for _, k := range order {
		observe(k.token, values[k])
	}
}

func (c *Client) backingIssueSerial(ctx context.Context, owner, repo string, members []OrgBackingMember, out []map[string]any) error {
	for i, member := range members {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := c.GetOrgBackingIssue(ctx, owner, repo, member.Number, nil)
		for retryFiniteRead(ctx, err) {
			row, err = c.GetOrgBackingIssue(ctx, owner, repo, member.Number, nil)
		}
		if err != nil {
			return err
		}
		if row["node_id"] != member.NodeID {
			return backingAssertion(member.Number, "graphql_rest_parent_node")
		}
		out[i] = row
	}
	return nil
}
