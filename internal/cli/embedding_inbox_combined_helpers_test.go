package cli

import (
	"github.com/openclaw/gitcrawl/internal/store"
	"testing"
)

func dispatchPut(t *testing.T, s *store.Store, key, value string) {
	t.Helper()
	if err := s.SetAnalyticsState(t.Context(), key, value); err != nil {
		t.Fatal(err)
	}
}
