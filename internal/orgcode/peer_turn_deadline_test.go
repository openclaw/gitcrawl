package orgcode

import (
	"context"
	"errors"
	"testing"
	"time"
)

type deadlineSource struct {
	*fixture
	block    string
	failure  error
	cancel   context.CancelFunc
	attempts []string
}

func (f *deadlineSource) FetchBlob(ctx context.Context, id string, n int64) ([]byte, error) {
	f.attempts = append(f.attempts, id)
	if id == f.block {
		if f.cancel != nil {
			f.cancel()
		}
		<-ctx.Done()
		if f.failure != nil {
			return nil, f.failure
		}
		return nil, ctx.Err()
	}
	return f.fixture.FetchBlob(ctx, id, n)
}
func TestPeerTurnDeadline(t *testing.T) {
	for _, which := range []string{"engine", "parent", "parent_deadline", "upstream", "compound"} {
		t.Run(which, func(t *testing.T) {
			p := t.TempDir()
			f := fixtureDB()
			a, b := f.blob("a", "one"), f.blob("b", "two")
			h := head(f.tree("", a, b))
			e := openTest(t, p, h, Limits{})
			obj := &deadlineSource{fixture: f, block: b.SHA}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failure := errors.New("provider or authority failure")
			switch which {
			case "parent":
				obj.cancel = cancel
			case "parent_deadline":
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 100*time.Millisecond)
				defer stop()
			case "upstream":
				obj.failure = failure
			case "compound":
				obj.failure = errors.Join(context.DeadlineExceeded, failure)
			}
			r, err := e.Step(ctx, obj, Budget{MaxRequests: 4, MaxWork: 512, MaxBlobBytes: 2 << 20, MaxDuration: 200 * time.Millisecond})
			switch which {
			case "engine":
				if err != nil || r.Complete || r.FilesIndexed != 1 || r.BytesIndexed != 3 {
					t.Fatalf("local duration terminated wave instead of yielding durable checkpoint: %+v err=%v", r, err)
				}
			case "parent":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("lost parent error: %v", err)
				}
			case "parent_deadline":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("swallowed parent clock: %v", err)
				}
			default:
				if !errors.Is(err, failure) {
					t.Fatalf("lost provider error: %v", err)
				}
			}
			if len(obj.attempts) != 2 {
				t.Fatal(obj.attempts)
			}
			e.Close()
			e = openTest(t, p, h, Limits{})
			obj.block = ""
			before := f.calls
			r, err = e.Step(t.Context(), obj, Budget{MaxRequests: 1, MaxWork: 512, MaxBlobBytes: 2 << 20, MaxDuration: 5 * time.Second})
			if err != nil || !r.Complete || r.FilesIndexed != 2 || r.BytesIndexed != 6 || f.calls-before != 1 || obj.attempts[2] != b.SHA {
				t.Fatalf("resume lost or refetched verified data: %+v %v calls=%v", r, err, obj.attempts)
			}
			r2, err := e.Step(t.Context(), nil, Budget{})
			if err != nil || r2 != r {
				t.Fatalf("completed same-head resume not a no-op: %+v %v", r2, err)
			}
		})
	}
}
