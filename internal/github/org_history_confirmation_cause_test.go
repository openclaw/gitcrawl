package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestOrgHistoryConfirmationPreservesItsFailureReasonAndWithdrawal(t *testing.T) {
	const secret = "raw-body-and-private-header-canary"
	for _, v := range []struct {
		source error
		code   string
	}{
		{&RequestError{Status: 403, Headers: http.Header{"Authorization": []string{secret}}}, "http_status"},
		{context.DeadlineExceeded, "deadline"},
		{errOrgIdentity, "source_identity_unverified"},
	} {
		err := fmt.Errorf("precommit: %w", errors.Join(errOrgConfirmation, fmt.Errorf("%s: %w", secret, v.source)))
		got := RequestFailureEvidence(err)
		raw, _ := json.Marshal(got)
		if !IsOrgIdentityError(err) || !errors.Is(err, v.source) || got["code"] != v.code || strings.Contains(string(raw), secret) {
			t.Fatal("confirmation receipt altered authority or leaked data", got)
		}
	}
	err := errors.Join(errors.New(secret), &RequestError{Status: 403})
	if got := RequestFailureEvidence(err); got["category"] != "unknown" {
		t.Fatal("unrelated joined causes changed priority", got)
	}
}
