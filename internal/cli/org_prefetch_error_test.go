package cli

import (
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"net/http"
	"testing"
)

func TestFrontierRestartDoesNotMaskJoinedBackingThrottle(t *testing.T) {
	missing := &gh.HistoryFailure{Stage: "missing_item", Number: 17}
	if !frontierChanged(missing, []int{17}) {
		t.Fatal("ordinary permanent missing parent no longer enters recovery")
	}
	for _, stop := range []error{&gh.RequestError{Status: 429, Headers: http.Header{"Retry-After": []string{"60"}}}, &gh.RateLimitReserveError{}} {
		if frontierChanged(errors.Join(missing, stop), []int{17}) {
			t.Fatal("source tried a new confirmation after provider reserve/stop")
		}
	}
}
