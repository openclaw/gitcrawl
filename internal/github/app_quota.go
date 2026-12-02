package github

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const appQuotaGraphQLField = "gitcrawlAppQuota"

type appQuotaGraphQLRequestKey struct{}

type appQuotaGraphQLEvidence struct {
	Cost      int
	Limit     int
	Remaining *int
	ResetAt   time.Time
}

// AppQuotaGraphQLAccounting reports only aggregate accounting for this client.
type AppQuotaGraphQLAccounting struct {
	Outcomes         map[string]int              `json:"sharedGraphQLQuota,omitempty"`
	WindowMismatches *AppQuotaGraphQLWindowStats `json:"sharedGraphQLQuotaWindowMismatches,omitempty"`
}

// AppQuotaGraphQLWindowStats compares response reset times to the claim and ledger.
type AppQuotaGraphQLWindowStats struct {
	Causes                map[string]int `json:"causes"`
	BodyMinusClaimMillis  [2]int64       `json:"bodyMinusClaimMillis"`
	BodyMinusLedgerMillis [2]int64       `json:"bodyMinusLedgerMillis"`
}

// Scope the quota files to the installation, which owns both resource limits.
type appQuota struct {
	dir        string
	identity   string
	mu         sync.Mutex
	accounting AppQuotaGraphQLAccounting
}

type appQuotaRequest struct {
	root      *os.Root
	lock      *os.File
	stateFile string
	debt      appQuotaDebt
	cost      int
	observed  RateLimitSnapshot
	graphql   *appQuota
	outcome   string
	mismatch  struct {
		cause        string
		claimOffset  int64
		ledgerOffset int64
	}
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
	request := &appQuotaRequest{root: root, lock: lock, stateFile: name + ".json"}
	if resource == "graphql" {
		request.graphql = q
	}
	return request, nil
}

func (r *appQuotaRequest) close() {
	r.lock.Close()
	r.root.Close()
	if q := r.graphql; q != nil && r.outcome != "" {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.accounting.Outcomes == nil {
			q.accounting.Outcomes = make(map[string]int)
		}
		q.accounting.Outcomes[r.outcome]++
		if r.outcome == "differentWindow" {
			d := r.mismatch
			stats := q.accounting.WindowMismatches
			if stats == nil {
				stats = &AppQuotaGraphQLWindowStats{
					Causes:                make(map[string]int),
					BodyMinusClaimMillis:  [2]int64{d.claimOffset, d.claimOffset},
					BodyMinusLedgerMillis: [2]int64{d.ledgerOffset, d.ledgerOffset},
				}
				q.accounting.WindowMismatches = stats
			}
			stats.Causes[d.cause]++
			stats.BodyMinusClaimMillis[0] = min(stats.BodyMinusClaimMillis[0], d.claimOffset)
			stats.BodyMinusClaimMillis[1] = max(stats.BodyMinusClaimMillis[1], d.claimOffset)
			stats.BodyMinusLedgerMillis[0] = min(stats.BodyMinusLedgerMillis[0], d.ledgerOffset)
			stats.BodyMinusLedgerMillis[1] = max(stats.BodyMinusLedgerMillis[1], d.ledgerOffset)
		}
	}
}

// SharedGraphQLQuotaAccounting counts the settlement outcomes of durable
// GraphQL reservations made by this client.
func (c *Client) SharedGraphQLQuotaAccounting() AppQuotaGraphQLAccounting {
	q := c.appQuota
	if q == nil {
		return AppQuotaGraphQLAccounting{}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	result := AppQuotaGraphQLAccounting{Outcomes: maps.Clone(q.accounting.Outcomes)}
	if q.accounting.WindowMismatches != nil {
		stats := *q.accounting.WindowMismatches
		stats.Causes = maps.Clone(stats.Causes)
		result.WindowMismatches = &stats
	}
	return result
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
	if r.graphql != nil {
		// This admitted request can be charged in the later observed window.
		// Hold the existing balance and estimates through that reset too.
		r.debt.Reset = max(r.debt.Reset, snapshot.ResetAt.Unix())
	}
	r.debt.Points += cost
	r.cost = cost
	r.observed = snapshot
	if err := r.save(); err != nil {
		return err
	}
	r.outcome = "responseUnconfirmed"
	return nil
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
		r.cost = 0
	}
	if r.debt == previous {
		return nil
	}
	if err := r.save(); err != nil {
		return err
	}
	if r.cost == 0 {
		r.outcome = "headerConfirmed"
	}
	return nil
}

func (r *appQuotaRequest) settleGraphQL(evidence appQuotaGraphQLEvidence, reserve *rateLimitReserve) error {
	if r.cost == 0 {
		return nil
	}
	if evidence.Cost <= 0 || evidence.Remaining == nil {
		r.outcome = "bodyUnavailable"
		return nil
	}
	sample := RateLimitSnapshot{Limit: evidence.Limit, Remaining: *evidence.Remaining, ResetAt: evidence.ResetAt}
	now := time.Now()
	floor, err := reserve.floor(sample)
	if err != nil {
		r.outcome = "bodyUnavailable"
		return nil
	}
	r.outcome = "differentWindow"
	if !r.debt.retainsWindow(sample.ResetAt.Unix(), now.Unix()) {
		r.recordWindowMismatch("expired", sample.ResetAt, r.debt.Reset)
		return nil
	}
	previous := r.debt
	r.debt.observe(sample, floor, now)
	claimMatches := sample.ResetAt.Equal(r.observed.ResetAt)
	ledgerMatches := sample.ResetAt.Unix() == previous.Reset
	earlierWindow := sample.ResetAt.Before(r.observed.ResetAt) && sample.ResetAt.Unix() < previous.Reset
	if sample.Limit != r.observed.Limit {
		r.outcome = "differentLimit"
	} else if (claimMatches && ledgerMatches) || earlierWindow {
		// The body cost belongs to this query. When its reset is earlier than
		// both observations, debit that cost through the later ledger expiry
		// without restoring balance or clearing another request's debt.
		r.debt.Remaining = min(max(0, previous.Remaining-evidence.Cost), r.debt.Remaining)
		r.debt.Points -= r.cost
		r.cost = 0
	} else {
		cause := "both"
		if claimMatches {
			cause = "ledger"
		} else if ledgerMatches {
			cause = "claim"
		}
		r.recordWindowMismatch(cause, sample.ResetAt, previous.Reset)
	}
	if r.debt == previous {
		return nil
	}
	if err := r.save(); err != nil {
		r.outcome = "responseUnconfirmed"
		return err
	}
	if r.cost == 0 {
		r.outcome = "bodyConfirmed"
	}
	return nil
}

func (r *appQuotaRequest) recordWindowMismatch(cause string, response time.Time, ledgerReset int64) {
	r.mismatch.cause = cause
	r.mismatch.claimOffset = response.Sub(r.observed.ResetAt).Milliseconds()
	// The ledger comparison uses whole seconds even when the provider sends fractions.
	r.mismatch.ledgerOffset = response.Truncate(time.Second).Sub(time.Unix(ledgerReset, 0)).Milliseconds()
}

func withAppQuotaGraphQLField(query string) string {
	before, after, found := strings.Cut(query, "{")
	if !found {
		return query
	}
	// The App sends fixed read queries with no default input objects.
	return before + "{ " + appQuotaGraphQLField + ": rateLimit { cost limit remaining resetAt } " + after
}

// Skip ordinary values without copying potentially large provider content.
type skipAppQuotaJSON struct{}

func (*skipAppQuotaJSON) UnmarshalJSON([]byte) error { return nil }

// Strip the internal field without re-encoding provider values used as evidence.
func takeAppQuotaGraphQLField(data json.RawMessage) (json.RawMessage, appQuotaGraphQLEvidence, error) {
	var evidence appQuotaGraphQLEvidence
	decoder := json.NewDecoder(bytes.NewReader(data))
	if open, err := decoder.Token(); err != nil || open != json.Delim('{') {
		return data, evidence, nil
	}
	var from, to int64
	var skip skipAppQuotaJSON
	for first := true; decoder.More(); first = false {
		start := decoder.InputOffset()
		key, err := decoder.Token()
		if err != nil {
			return nil, appQuotaGraphQLEvidence{}, err
		}
		if key != appQuotaGraphQLField {
			if err := decoder.Decode(&skip); err != nil {
				return nil, appQuotaGraphQLEvidence{}, err
			}
			continue
		}
		if to != 0 {
			return nil, appQuotaGraphQLEvidence{}, errors.New("duplicate GraphQL quota alias")
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, appQuotaGraphQLEvidence{}, err
		}
		from, to = start, decoder.InputOffset()
		if first && decoder.More() {
			// There is no preceding comma when the provider returned the alias first.
			to += int64(bytes.IndexByte(data[to:], ',')) + 1
		}
		evidence = decodeAppQuotaGraphQLEvidence(value)
	}
	if to == 0 {
		return data, evidence, nil
	}
	return append(data[:from], data[to:]...), evidence, nil
}

func decodeAppQuotaGraphQLEvidence(value json.RawMessage) appQuotaGraphQLEvidence {
	var evidence appQuotaGraphQLEvidence
	decoder := json.NewDecoder(bytes.NewReader(value))
	if open, err := decoder.Token(); err != nil || open != json.Delim('{') {
		return evidence
	}
	members := map[string]any{
		"cost":      &evidence.Cost,
		"limit":     &evidence.Limit,
		"remaining": &evidence.Remaining,
		"resetAt":   &evidence.ResetAt,
	}
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		target := members[key]
		if err != nil || !ok || target == nil || decoder.Decode(target) != nil {
			return appQuotaGraphQLEvidence{}
		}
		delete(members, key)
	}
	if len(members) != 0 {
		return appQuotaGraphQLEvidence{}
	}
	return evidence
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
