package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/openai"
	"github.com/openclaw/gitcrawl/internal/store"
)

type nativeOrgRunnerKey struct{}
type nativeOrgRunnerLease struct {
	file    *os.File
	archive string
}
type nativeManifestGuardKey struct{}
type nativePolicyEntry struct{ ID, Node, Repository, SHA256 string }
type nativePolicyManifest struct {
	Schema          string
	OrgID           string `json:"org_id"`
	Archive         string `json:"archive_identity"`
	Epoch           string `json:"journal_epoch"`
	Generation      int64  `json:"journal_generation"`
	Endpoint, Model string
	Dimensions      int
	Entries         []nativePolicyEntry
}

func orgPolicySet(cfg config.Config, w *orgWatch) (nativePolicyManifest, error) {
	var m nativePolicyManifest
	file := cfg.OpenAI.NativeInboxManifest
	if !filepath.IsAbs(file) || len(cfg.OpenAI.NativeInboxManifestSHA256) != 64 {
		return m, errors.New("native policy manifest identity missing")
	}
	f, err := os.Open(file)
	if err != nil {
		return m, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 512<<10 {
		return m, errors.New("invalid native policy manifest")
	}
	b, err := io.ReadAll(io.LimitReader(f, 512<<10+1))
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != cfg.OpenAI.NativeInboxManifestSHA256 {
		return m, errors.New("native policy manifest digest changed")
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&m); err != nil {
		return m, err
	}
	if m.Schema != "gitcrawl.studio-source-embedding-policies.v1" || m.Archive != w.archiveIdentity || m.OrgID != strconv.FormatInt(w.orgID, 10) || m.Epoch == "" || m.Generation < 1 || m.Endpoint != openai.ClawRouterNativeBase || m.Model != "text-embedding-3-large" || m.Dimensions != 3072 || len(m.Entries) > 1024 {
		return m, errors.New("native policy scope mismatch")
	}
	var prior int64
	names, nodes := map[string]bool{}, map[string]bool{}
	for _, e := range m.Entries {
		n := coverageID(e.ID)
		if n <= prior || e.Node == "" || names[e.Repository] || nodes[e.Node] || len(e.SHA256) != 64 {
			return m, errors.New("ambiguous policy set")
		}
		prior = n
		nodes[e.Node] = true
		names[e.Repository] = true
	}
	return m, nil
}

func rootPolicyMatches(m nativePolicyManifest, p inboxApproval, e nativePolicyEntry) bool {
	return p.Egress && p.ArchiveIdentity == m.Archive && p.JournalEpoch == m.Epoch && p.JournalGeneration == m.Generation && p.Endpoint == m.Endpoint &&
		p.Policy.OrgID == m.OrgID && p.Policy.ProviderID == e.ID && p.Policy.NodeID == e.Node && p.Policy.Repository == e.Repository && p.Policy.Model == m.Model && p.Policy.Dimensions == m.Dimensions && p.Policy.Basis == "title_original" && !p.Policy.IncludeClosed
}

// Only the sole ordinary org watcher runs this local queue. The selected native
// command still validates the fresh grant, source contributors, version, actual
// model and original dispatch/runner fence before a request and settlement.
func (a *App) orgModelIdle(ctx context.Context, s *store.Store, w *orgWatch, live []gh.OrgRepository, due time.Time) {
	cfg, err := config.LoadRuntime(a.configPath)
	if err != nil || cfg.OpenAI.NativeInboxManifest == "" || ctx.Value(nativeOrgRunnerKey{}) == nil {
		return
	}
	end := due.Add(-orgPrimaryMargin)
	wave, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	if time.Until(end) < orgMinTurnWindow || wave.Err() != nil {
		return
	}
	w.mu.RLock()
	blocked := w.publicationFailed || !w.current.Complete
	w.mu.RUnlock()
	if blocked {
		return
	}
	m, err := orgPolicySet(cfg, w)
	if err != nil {
		fmt.Fprintln(a.Stderr, `{"event":"native_model_manifest_unavailable"}`)
		return
	}
	if err = s.CheckInboxJournal(wave, m.Epoch, m.Generation); err != nil {
		fmt.Fprintln(a.Stderr, `{"event":"native_model_journal_unavailable"}`)
		return
	}
	enrolled := make(map[int64]gh.OrgRepository, len(live))
	for _, r := range live {
		enrolled[r.ID] = r
	}
	const lastKey = "org_native_model_last_v1:"
	const cooldownKey = "org_native_model_cooldown_v1:"
	stored, e := orgNotBefore(wave, s, cooldownKey+w.org)
	if e != nil {
		return
	}
	if w.modelRetryUntil.After(stored) {
		if e = s.SetAnalyticsState(wave, cooldownKey+w.org, w.modelRetryUntil.Format(time.RFC3339Nano)); e != nil {
			fmt.Fprintln(a.Stderr, `{"event":"native_model_cooldown_persistence_deferred"}`)
			return
		}
		stored = w.modelRetryUntil
	}
	if time.Now().Before(stored) {
		return
	}
	lastRaw, err := s.AnalyticsState(wave, lastKey+w.org)
	if err != nil {
		return
	}
	var last int64
	if lastRaw != "" {
		last, err = strconv.ParseInt(lastRaw, 10, 64)
		if err != nil {
			return
		}
	}
	start := sort.Search(len(m.Entries), func(i int) bool { return coverageID(m.Entries[i].ID) > last })
	for i := 0; i < len(m.Entries) && time.Until(end) >= orgMinTurnWindow; i++ {
		entry := m.Entries[(start+i)%len(m.Entries)]
		id := coverageID(entry.ID)
		repo, ok := enrolled[id]
		if !ok || repo.NodeID != entry.Node || repo.FullName != entry.Repository || !w.allowActor(repo.NodeID, repo.FullName) {
			continue
		}
		file := filepath.Join(filepath.Dir(cfg.OpenAI.NativeInboxManifest), entry.ID+".json")
		p, e := readInboxApproval(file, entry.SHA256)
		validUntil, clockErr := time.Parse(time.RFC3339Nano, p.ExpiresAt)
		if e != nil || clockErr != nil || !time.Now().Add(4*time.Second).Before(validUntil) || p.Archive != cfg.DBPath || !rootPolicyMatches(m, p, entry) {
			continue
		}
		raw, e := s.AnalyticsState(wave, fmt.Sprintf("native_embed_inbox_v1:p:%d", p.Policy.RepoID))
		if e != nil {
			return
		}
		var status struct {
			Seeded bool
			Policy store.InboxPolicy
		}
		var parked bool
		if raw != "" {
			if json.Unmarshal([]byte(raw), &status) != nil || status.Policy.ApprovalDigest != entry.SHA256 {
				continue
			}
			if status.Seeded {
				var has bool
				e = s.DB().QueryRowContext(wave, "select exists(select 1 from analytics_collection_state where name glob ?)", fmt.Sprintf("native_embed_inbox_v1:q:%d:*", p.Policy.RepoID)).Scan(&has)
				if e != nil {
					return
				}
				if !has {
					continue
				}
			}
		} else {
			e = s.DB().QueryRowContext(wave, "select exists(select 1 from analytics_collection_state where name=?)", fmt.Sprintf("native_embed_inbox_v1:parked:%d", p.Policy.RepoID)).Scan(&parked)
			if e != nil {
				return
			}
			if parked {
				continue
			}
		}
		if e = s.SetAnalyticsState(wave, lastKey+w.org, entry.ID); e != nil {
			return
		}
		checkRoot := func() error {
			latest, err := config.LoadRuntime(a.configPath)
			if err != nil {
				return err
			}
			if latest.OpenAI.NativeInboxManifest != cfg.OpenAI.NativeInboxManifest || latest.OpenAI.NativeInboxManifestSHA256 != cfg.OpenAI.NativeInboxManifestSHA256 {
				return errors.New("native policy set changed")
			}
			raw, err := os.Open(cfg.OpenAI.NativeInboxManifest)
			if err != nil {
				return err
			}
			defer raw.Close()
			b, err := io.ReadAll(io.LimitReader(raw, 512<<10+1))
			if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != cfg.OpenAI.NativeInboxManifestSHA256 {
				return errors.New("native policy set changed")
			}
			leaf, err := readInboxApproval(file, entry.SHA256)
			if err != nil || !rootPolicyMatches(m, leaf, entry) || leaf.Archive != latest.DBPath {
				return errors.New("native leaf policy changed")
			}
			expires, err := time.Parse(time.RFC3339Nano, leaf.ExpiresAt)
			if err != nil || !time.Now().Add(4*time.Second).Before(expires) {
				return errors.New("native leaf policy expired")
			}
			return nil
		}
		if err := checkRoot(); err != nil {
			return
		}
		scoped := context.WithValue(wave, nativeManifestGuardKey{}, checkRoot)
		worker := New()
		worker.configPath = a.configPath
		worker.format = FormatJSON
		worker.Stderr = io.Discard
		invoke := func(verb string) (map[string]any, error) {
			var b bytes.Buffer
			worker.Stdout = &b
			e := worker.runEmbeddingInbox(scoped, []string{verb, "--policy", file, "--sha256", entry.SHA256, "--limit", "8", "--scan", "128", "--timeout", "22s", "--json"})
			if e != nil {
				return nil, e
			}
			var event map[string]any
			e = json.Unmarshal(b.Bytes(), &event)
			return event, e
		}
		if raw == "" {
			if e := prepareOrgModelOwner(scoped, s, w, repo, p.Policy.RepoID); e != nil {
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_model_owner_deferred", "repository_id": entry.ID})
				continue
			}
			if _, e = invoke("enroll"); e != nil {
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_model_enrollment_deferred", "repository_id": entry.ID})
				continue
			}
		}
		data, e := invoke("step")
		if e != nil {
			var api *openai.APIError
			var attempt *inboxAttemptError
			dispatched := errors.As(e, &attempt)
			status, requests, settled := 0, 0, 0
			if dispatched {
				requests = attempt.requests
				settled = attempt.settled
			}
			var wait time.Duration
			if errors.As(e, &api) {
				status = api.Status
				wait = api.RetryAfter
			}
			if dispatched || status == 429 || status == 401 || status == 403 || status >= 500 {
				if wait <= 0 {
					wait = time.Minute
				}
				until := time.Now().UTC().Add(wait)
				if w.modelRetryUntil.After(until) {
					until = w.modelRetryUntil
				}
				if stored.After(until) {
					until = stored
				}
				w.modelRetryUntil = until
				save, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
				persistErr := s.SetAnalyticsState(save, cooldownKey+w.org, until.Format(time.RFC3339Nano))
				stop()
				if persistErr != nil {
					fmt.Fprintln(a.Stderr, `{"event":"native_model_cooldown_persistence_deferred"}`)
				}
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_model_provider_deferred", "http_status": status, "provider_requests": requests, "settled": settled, "retry_at": until})
				return
			}
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_model_turn_deferred", "repository_id": entry.ID})
			continue
		}
		data["event"] = "native_model_turn"
		data["repository_id"] = entry.ID
		_ = json.NewEncoder(a.Stderr).Encode(data)
	}
}

// Missing owner fields may be promoted only by the existing provider-authenticated
// repository/default-head protocol. Conflicting tuples, revocation and shared
// quota protection retain the normal org-watch denial.
func activeOrgModelScope(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if guard, ok := ctx.Value(nativeManifestGuardKey{}).(func() error); ok {
		return guard()
	}
	return nil
}
func prepareOrgModelOwner(ctx context.Context, s *store.Store, w *orgWatch, r gh.OrgRepository, localID int64) error {
	missing, err := s.OrgCodeHeadOwnerMissing(ctx, w.org, strconv.FormatInt(w.orgID, 10), strconv.FormatInt(r.ID, 10), r.NodeID, r.FullName, localID)
	if err != nil || !missing {
		return err
	}
	if w.expansion == nil || w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
		return errOrgCooldown
	}
	turn, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return w.runSelected(ctx, turn, s, r, func(bound context.Context) error {
		if err := activeOrgModelScope(bound); err != nil {
			return err
		}
		bound = gh.WithOrgCodeGrant(bound, func(c context.Context, which gh.OrgRepository) error {
			if which != r {
				return gh.ErrOrgCodeGrant
			}
			if err := activeOrgModelScope(c); err != nil {
				return err
			}
			return w.codeGrant(c, s, r)
		})
		at := time.Now().UTC()
		if _, err := w.expansion.OrgCodeHead(bound, r); err != nil {
			return err
		}
		if err := w.codeGrant(bound, s, r); err != nil {
			return err
		}
		if err := activeOrgModelScope(bound); err != nil {
			return err
		}
		got, err := s.BindOrgCodeHeadOwner(bound, w.org, strconv.FormatInt(w.orgID, 10), strconv.FormatInt(r.ID, 10), r.NodeID, r.FullName, at)
		if err != nil {
			return err
		}
		if got != localID {
			return errors.New("verified native repository row changed")
		}
		return nil
	})
}
