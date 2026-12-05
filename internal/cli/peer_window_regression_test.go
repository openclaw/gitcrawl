//go:build darwin || linux

package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

// No socket: hold one immutable object until the actual production engine's
// deadline. Keep the repository turn, outer idle window and authority live.
type stallOnePeerObject struct {
	*ownerCodeFixture
	suffix string
	stalls int
	mode   string
	cancel context.CancelFunc
}

func (s *stallOnePeerObject) RoundTrip(r *http.Request) (*http.Response, error) {
	if s.stalls == 0 && strings.HasSuffix(r.URL.Path, s.suffix) {
		s.stalls++
		if s.mode == "parent" {
			s.cancel()
		}
		if s.mode == "early" {
			return nil, context.DeadlineExceeded
		}
		<-r.Context().Done()
		switch s.mode {
		case "mixed":
			return nil, fmt.Errorf("private fixture label: %w", errors.Join(r.Context().Err(), io.ErrUnexpectedEOF))
		case "revoked":
			if e := s.w.revoke(s.t.Context(), s.s, pollPeer); e != nil {
				s.t.Fatal(e)
			}
		}
		return nil, fmt.Errorf("private fixture label: %w", r.Context().Err())
	}
	return s.ownerCodeFixture.RoundTrip(r)
}
func TestPeerWindowAfterEngineDeadline(t *testing.T) {
	for _, mode := range []string{"pure", "mixed", "revoked", "early", "parent"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			f := newOwnerCode(t, true)
			files := map[string]string{"a": "first", "b": "second"}
			f.head = f.revision("main", "a", files)
			st := &stallOnePeerObject{ownerCodeFixture: f, suffix: "/git/blobs/" + ownerCodeOID("blob", []byte("second"))}
			f.c = gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(context.Context) (string, error) { return f.token, nil }, HTTPClient: &http.Client{Transport: st}})
			f.w.expansion = f.c.OrgExpansionClient()
			ctx := gh.WithOrgID(t.Context(), 42)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			st.mode, st.cancel = mode, cancel
			oldGrant := f.w.current
			cursor := "org_code_last_id_v1:example"
			dispatchPut(t, f.s, cursor, strconv.FormatInt(sliceRepo.ID, 10))
			start := time.Now()
			f.app.orgCodeIdle(ctx, f.s, f.w, []gh.OrgRepository{pollPeer, sliceRepo}, start.Add(time.Minute))
			if st.stalls != 1 || f.state(ownerPeerReceipt) != "" || f.progress().Status != "staging" {
				t.Fatalf("bad partial state stalls=%d log=%s", st.stalls, &f.log)
			}
			if mode == "pure" {
				if !strings.Contains(f.log.String(), `"outcome":"staging"`) || f.state(cursor) != strconv.FormatInt(sliceRepo.ID, 10) || f.calls["head:"+sliceRepo.FullName] != 1 || !strings.Contains(f.log.String(), `"outcome":"empty_repository"`) {
					t.Fatalf("whole idle wave ended on local slice before next eligible repo: %s", &f.log)
				}
			} else {
				want := "incomplete"
				if mode == "revoked" {
					want = "not_authorized"
				}
				if f.state(cursor) != strconv.FormatInt(pollPeer.ID, 10) || f.calls["head:"+sliceRepo.FullName] != 0 || !strings.Contains(f.log.String(), `"outcome":"`+want+`"`) {
					t.Fatalf("wave continued or misclassified %s: %s", mode, &f.log)
				}
			}
			if strings.Contains(f.log.String(), "private fixture label") {
				t.Fatal("raw error in log")
			}
			if mode == "revoked" {
				if f.w.allowActor(pollPeer.NodeID, pollPeer.FullName) {
					t.Fatal("still admitted")
				}
				if err := f.w.storeSnapshot(t.Context(), f.s, oldGrant); err != nil {
					t.Fatal(err)
				}
			}
			f.expectStep("accepted")
			f.accepted(f.head, files, start)
			if f.calls["trees:"+f.head.Tree] != 1 || f.calls["blobs:"+ownerCodeOID("blob", []byte("first"))] != 1 {
				t.Fatal("verified tree/blob repeated", f.calls)
			}
		})
	}
}
