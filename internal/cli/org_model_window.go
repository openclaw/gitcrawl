package cli

import (
	"context"
	"errors"
	"github.com/openclaw/gitcrawl/internal/store"
	"strconv"
	"strings"
	"sync"
	"time"
)

var errNativeModelWindow = errors.New("ordinary native model window is closed")
var errNativeInboxDispatchBusy = errors.New("native inbox dispatch busy")

type nativeLiveModelKey struct{}
type nativePollModelWindow struct {
	ctx  context.Context
	stop context.CancelFunc
	due  time.Time
}
type nativeModelWindows struct {
	mu     sync.Mutex
	active nativePollModelWindow
}

func (w *orgWatch) setNativeModelWindow(ctx context.Context, due time.Time) {
	w.modelWindows.mu.Lock()
	defer w.modelWindows.mu.Unlock()
	if w.modelWindows.active.stop != nil {
		w.modelWindows.active.stop()
	}
	w.modelWindows.active = nativePollModelWindow{}
	if due.IsZero() || time.Until(due.Add(-orgPrimaryMargin)) < orgMinTurnWindow {
		return
	}
	bound, stop := context.WithDeadline(ctx, due.Add(-orgPrimaryMargin))
	w.modelWindows.active = nativePollModelWindow{bound, stop, due}
}
func (w *orgWatch) nativeModelWindow() (nativePollModelWindow, bool) {
	w.modelWindows.mu.Lock()
	defer w.modelWindows.mu.Unlock()
	v := w.modelWindows.active
	return v, v.ctx != nil && v.ctx.Err() == nil && time.Until(v.due.Add(-orgPrimaryMargin)) > 0
}
func withLiveModelGrant(ctx context.Context, p store.InboxPolicy, fn func(context.Context) error) error {
	w, ok := ctx.Value(nativeLiveModelKey{}).(*orgWatch)
	if !ok {
		return fn(ctx)
	}
	// Publication locks memory before the archive fence. Use the same order
	// across a model write/settlement so a failed withdrawal cannot be followed
	// with stale persisted authority.
	w.mu.RLock()
	defer w.mu.RUnlock()
	window, ok := w.nativeModelWindow()
	if !ok {
		return errNativeModelWindow
	}
	g := w.current
	expiry, e := time.Parse(time.RFC3339Nano, g.Expires)
	if w.publicationFailed || !g.Complete || g.OrgID != p.OrgID || g.OrgLogin != strings.SplitN(p.Repository, "/", 2)[0] || e != nil || !time.Now().Add(4*time.Second).Before(expiry) {
		return errors.New("live native source membership withdrawn")
	}
	n := 0
	for _, r := range g.Repositories {
		if r.ID == p.ProviderID || r.Node == p.NodeID || r.Name == p.Repository {
			if r.ID != p.ProviderID || r.Node != p.NodeID || r.Name != p.Repository || r.Visibility != "public" || (r.Membership != "public_org" && r.Membership != "installation") {
				return errors.New("native source identity changed")
			}
			n++
		}
	}
	if n != 1 || g.OrgID != strconv.FormatInt(w.orgID, 10) {
		return errors.New("native source has no current matching grant")
	}
	bound, stop := context.WithDeadline(ctx, window.due.Add(-orgPrimaryMargin))
	release := context.AfterFunc(window.ctx, stop)
	defer release()
	defer stop()
	if e = window.ctx.Err(); e != nil {
		return errNativeModelWindow
	}
	e = fn(bound)
	if e != nil && ctx.Err() == nil && ((window.ctx.Err() != nil && (errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded))) || (errors.Is(e, context.DeadlineExceeded) && time.Until(window.due.Add(-orgPrimaryMargin)) <= 0)) {
		return errNativeModelWindow
	}
	return e
}
