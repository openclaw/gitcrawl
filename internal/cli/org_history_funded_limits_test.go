package cli

import (
	"context"
	"testing"
	"time"
)

func TestOrgFundedReservationKeepsNativeSourceBounds(t *testing.T) {
	for _, tc := range []struct{ seconds, quanta, retry, kind, want int }{{24, 4, 0, 0, 24}, {24, 4, 0, 1, 16}, {16, 4, 0, 1, 8}, {24, 3, 0, 1, 8}, {10, 9, 0, 0, 4}, {24, 9, 1, 1, 4}} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(tc.seconds)*time.Second)
		ctx = context.WithValue(ctx, orgHistoryBatchKey{}, &orgHistoryAttempt{wide: true, quanta: tc.quanta})
		got := orgFundedReservationLimit(ctx, tc.retry, tc.kind)
		cancel()
		if got != tc.want {
			t.Fatal(tc, got)
		}
	}
}
