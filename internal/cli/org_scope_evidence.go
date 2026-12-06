package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"time"
)

type orgWithdrawalTransition struct {
	Before, After string
	Target        orgBinding
	WasPresent    bool
}
type orgWithdrawalTransitionKey struct{}

type orgScopeAssertion struct {
	stage, scope string
	numbers      []int
	cause        error
}

func (e *orgScopeAssertion) Error() string { return e.cause.Error() }
func (e *orgScopeAssertion) Unwrap() error { return e.cause }
func scopeAssertion(stage, scope string, nums []int, e error) error {
	if e == nil {
		return nil
	}
	return &orgScopeAssertion{stage, scope, append([]int(nil), nums...), e}
}

type scopeWithdrawalReceipt struct {
	Schema         string         `json:"schema"`
	Repository     orgBinding     `json:"repository"`
	Before         string         `json:"prior_grant"`
	After          string         `json:"withdrawal_grant"`
	At             string         `json:"at"`
	Stage          string         `json:"stage"`
	AssertionScope string         `json:"assertion_scope"`
	Numbers        []int          `json:"numbers,omitempty"`
	NativeReason   string         `json:"native_reason,omitempty"`
	Provider       map[string]any `json:"provider,omitempty"`
}

func (w *orgWatch) rememberWithdrawal(ctx context.Context, s *store.Store, r gh.OrgRepository, old, after string, cause error) {
	item := scopeWithdrawalReceipt{Schema: "gitcrawl.org-withdrawal-evidence.v1", Repository: binding(r), Before: old, After: after, At: time.Now().UTC().Format(time.RFC3339Nano), Stage: "repository_confirmation", AssertionScope: "repository"}
	var assertion *orgScopeAssertion
	if errors.As(cause, &assertion) {
		item.Stage, item.AssertionScope = assertion.stage, assertion.scope
		if len(assertion.numbers) <= 25 {
			item.Numbers = append([]int(nil), assertion.numbers...)
		}
	}
	var native orgSliceIdentity
	if errors.As(cause, &native) {
		switch string(native) {
		case "unbound organization backing issue", "unbound organization history member", "unbound organization history response", "unexpected organization history member", "checkpoint repository identity changed":
			item.NativeReason = string(native)
		}
	}
	var backing *gh.OrgBackingAssertion
	var history *gh.HistoryFailure
	if errors.As(cause, &backing) && backing.Number > 0 {
		item.AssertionScope = "selected_parent"
		item.Numbers = []int{backing.Number}
		item.NativeReason = backing.Field
	} else if errors.As(cause, &history) && history.Number > 0 {
		item.Numbers = []int{history.Number}
		item.AssertionScope = "selected_parent"
	}
	if cause != nil {
		item.Provider = gh.RequestFailureEvidence(cause)
	}
	data, e := json.Marshal(item)
	if e != nil {
		return
	}
	// Authority was already withdrawn. A diagnostic write can neither prevent
	// revocation nor manufacture a subsequent positive grant.
	record, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	e = s.SetAnalyticsState(record, fmt.Sprintf("org_watch_withdrawal_evidence_v1:%d:%s", r.ID, after), string(data))
	if w.eventOutput != nil {
		_ = json.NewEncoder(w.eventOutput).Encode(map[string]any{"event": "org_source_scope_withdrawn", "receipt": item, "receipt_stored": e == nil})
	}
}
