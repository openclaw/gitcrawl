package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOrgWithdrawalDiagnosticKeepsExactScopeAndRealGrant(t *testing.T) {
	f := newDispatchPoll(t, 0)
	ctx := t.Context()
	old := f.w.current.Generation
	err := scopeAssertion("graphql_rest_parent_binding", "selected_parent", []int{272}, errors.Join(orgSliceIdentity("unbound organization backing issue"), errors.New("secret-fixture-provider-text")))
	if e := f.w.revoke(ctx, f.s, pollPeer, err); e != nil {
		t.Fatal(e)
	}
	after := f.w.current.Generation
	raw, e := f.s.AnalyticsState(ctx, fmt.Sprintf("org_watch_withdrawal_evidence_v1:%d:%s", pollPeer.ID, after))
	var v scopeWithdrawalReceipt
	if e != nil || json.Unmarshal([]byte(raw), &v) != nil || after == old || v.After != after || v.Before != old || v.Repository != binding(pollPeer) || v.Stage != "graphql_rest_parent_binding" || v.AssertionScope != "selected_parent" || len(v.Numbers) != 1 || v.Numbers[0] != 272 || v.NativeReason != "unbound organization backing issue" || strings.Contains(raw, "secret-fixture") {
		t.Fatal("withdrawal diagnostic did not retain scoped redacted cause", e)
	}
	if f.w.allowActor(pollPeer.NodeID, pollPeer.FullName) {
		t.Fatal("diagnostic changed actual negative authority")
	}
}

func TestOrgConcurrentWithdrawalsNeverReintroduceAnOlderPeer(t *testing.T) {
	f := newDispatchPoll(t, 0)
	ctx := t.Context()
	var group sync.WaitGroup
	errs := make(chan error, 2)
	for _, r := range []gh.OrgRepository{pollPeer, sliceRepo} {
		group.Add(1)
		go func() { defer group.Done(); errs <- f.w.revoke(ctx, f.s, r, errors.New("fixture provider text")) }()
	}
	group.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	if f.w.allowActor(pollPeer.NodeID, pollPeer.FullName) || f.w.allowActor(sliceRepo.NodeID, sliceRepo.FullName) {
		t.Fatal("a withdrawn peer was restored by a stale negative snapshot")
	}
}

func TestOrgWithdrawalEvidenceSurvivesExpiryCommittedByFence(t *testing.T) {
	f := newDispatchPoll(t, 0)
	ctx := t.Context()
	old := f.w.current.Generation
	f.w.mu.Lock()
	f.w.current.Expires = time.Now().UTC().Add(200 * time.Millisecond).Format(time.RFC3339Nano)
	f.w.mu.Unlock()
	e := f.w.revoke(ctx, f.s, pollPeer, scopeAssertion("primary_dispatch_denial", "unresolved", nil, errors.New("fixture failure")))
	if e == nil || f.w.current.Generation == old || f.w.current.Complete {
		t.Fatal("expected a committed no-authority expiration", e)
	}
	raw, e := f.s.AnalyticsState(ctx, fmt.Sprintf("org_watch_withdrawal_evidence_v1:%d:%s", pollPeer.ID, f.w.current.Generation))
	var v scopeWithdrawalReceipt
	if e != nil || json.Unmarshal([]byte(raw), &v) != nil || v.Before != old || v.After != f.w.current.Generation || v.Stage != "primary_dispatch_denial" {
		t.Fatal("missing committed-expiry evidence", v, e)
	}
}
