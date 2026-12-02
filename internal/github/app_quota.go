package github

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// Scope the quota files to the installation, which owns both resource limits.
type appQuota struct {
	dir      string
	identity string
}

type appQuotaRequest struct {
	root      *os.Root
	lock      *os.File
	stateFile string
	debt      appQuotaDebt
	cost      int
	observed  RateLimitSnapshot
}

type appQuotaDebt struct {
	Reset     int64
	Remaining int
	Floor     int
	Points    int
}

func (c *Client) reserveAppQuota(resource string, cost int, shared *appQuotaRequest) error {
	if shared != nil {
		snapshot, ok := c.reserve.snapshot(resource)
		if !ok {
			return errors.New("fresh rate limit required for shared GitHub App quota")
		}
		if !snapshot.ResetAt.IsZero() && !snapshot.ResetAt.After(time.Now()) {
			return &rateLimitStatusExpiredError{RateLimit: snapshot}
		}
		floor, err := c.reserve.floor(snapshot)
		if err != nil {
			return err
		}
		if err := shared.claim(snapshot, floor, cost); err != nil {
			return err
		}
	}
	return c.reserve.beforeRequest(resource, cost)
}

func newAppQuota(dir string, token AcquisitionToken) (*appQuota, error) {
	if !supportsAppQuota {
		return nil, errors.New("shared GitHub App quota is unavailable on this platform")
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return nil, errors.New("shared GitHub App quota requires an absolute directory path")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("shared GitHub App quota requires an existing private directory")
	}
	return &appQuota{dir: dir, identity: fmt.Sprintf("%d-%d", token.AppID, token.InstallationID)}, nil
}

func (q *appQuota) acquire(ctx context.Context, resource string) (*appQuotaRequest, error) {
	if resource != "core" && resource != "graphql" {
		return nil, errors.New("unsupported shared GitHub App quota resource")
	}
	root, err := os.OpenRoot(q.dir)
	if err != nil {
		return nil, fmt.Errorf("open shared GitHub App quota directory: %w", err)
	}
	name := q.identity + "-" + resource
	lock, err := lockAppQuota(ctx, root, name+".lock")
	if err != nil {
		root.Close()
		return nil, fmt.Errorf("lock shared GitHub App quota: %w", err)
	}
	return &appQuotaRequest{root: root, lock: lock, stateFile: name + ".json"}, nil
}

func (r *appQuotaRequest) close() {
	r.lock.Close()
	r.root.Close()
}

// Older uncertain responses remain charged until their quota window expires.
func (r *appQuotaRequest) claim(snapshot RateLimitSnapshot, floor, cost int) error {
	info, err := r.root.Lstat(r.stateFile)
	if err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 256 {
			return errors.New("invalid shared GitHub App quota state file")
		}
		f, err := r.root.Open(r.stateFile)
		if err != nil {
			return fmt.Errorf("open shared GitHub App quota state: %w", err)
		}
		data, readErr := io.ReadAll(io.LimitReader(f, 257))
		f.Close()
		if readErr != nil || len(data) > 256 || json.Unmarshal(data, &r.debt) != nil || r.debt.Points < 0 || r.debt.Remaining < 0 || r.debt.Floor <= 0 || r.debt.Reset <= 0 {
			return errors.New("invalid shared GitHub App quota state")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read shared GitHub App quota state: %w", err)
	}
	r.debt.observe(snapshot, floor, time.Now())
	available := r.debt.Remaining - r.debt.Points
	if available < r.debt.Floor || available-r.debt.Floor < cost {
		snapshot.Remaining = available
		// Persist the lower observation even when we refuse the request.
		if err := r.save(); err != nil {
			return err
		}
		return &RateLimitReserveError{RateLimit: snapshot, Reserve: r.debt.Floor}
	}
	r.debt.Points += cost
	r.cost = cost
	r.observed = snapshot
	return r.save()
}

func (d appQuotaDebt) retainsWindow(reset, now int64) bool {
	return d.Reset > now || d.Reset > 0 && reset > d.Reset && reset-d.Reset <= 60
}

func (d *appQuotaDebt) observe(snapshot RateLimitSnapshot, floor int, now time.Time) {
	reset := snapshot.ResetAt.Unix()
	if !d.retainsWindow(reset, now.Unix()) {
		*d = appQuotaDebt{Reset: reset, Remaining: snapshot.Remaining, Floor: floor}
		return
	}
	d.Remaining = min(d.Remaining, snapshot.Remaining)
	d.Floor = max(d.Floor, floor)
	if reset > d.Reset && reset-d.Reset <= 60 {
		d.Reset = reset
	}
}

func (r *appQuotaRequest) settle(snapshot RateLimitSnapshot, floor int) error {
	now := time.Now()
	if !r.debt.retainsWindow(snapshot.ResetAt.Unix(), now.Unix()) {
		return nil
	}
	previous := r.debt
	r.debt.observe(snapshot, floor, now)
	// A shifted reset or limit can still lower the shared balance. Only
	// matching quota evidence can remove this request's uncertainty.
	if snapshot.Limit == r.observed.Limit && snapshot.ResetAt.Equal(r.observed.ResetAt) &&
		snapshot.Remaining < previous.Remaining {
		r.debt.Points -= r.cost
	}
	if r.debt == previous {
		return nil
	}
	return r.save()
}

func (r *appQuotaRequest) save() error {
	raw, err := json.Marshal(r.debt)
	if err != nil {
		return err
	}
	name := ".quota-" + rand.Text()
	f, err := r.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer r.root.Remove(name)
	_, writeErr := f.Write(raw)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	closeErr := f.Close()
	if err = errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	if err := r.root.Rename(name, r.stateFile); err != nil {
		return err
	}
	dir, err := r.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
