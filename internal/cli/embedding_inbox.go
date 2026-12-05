package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/openai"
	"github.com/openclaw/gitcrawl/internal/store"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type inboxRoundTrip func(*http.Request) (*http.Response, error)

func (f inboxRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type inboxApproval struct {
	Format, Archive, ArchiveIdentity, JournalEpoch, Endpoint, ExpiresAt string
	JournalGeneration                                                   int64
	Egress                                                              bool
	Policy                                                              store.InboxPolicy
}

func readInboxApproval(path, want string) (inboxApproval, error) {
	var p inboxApproval
	if !filepath.IsAbs(path) || len(want) != 64 {
		return p, errors.New("explicit absolute policy and SHA-256 required")
	}
	f, e := os.Open(path)
	if e != nil {
		return p, e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil {
		return p, e
	}
	if !st.Mode().IsRegular() || st.Size() > 16384 || st.Mode().Perm()&0077 != 0 {
		return p, errors.New("expected private regular inbox approval")
	}
	b, e := io.ReadAll(io.LimitReader(f, 16385))
	if e != nil {
		return p, e
	}
	if fmt.Sprintf("%x", sha256.Sum256(b)) != want {
		return p, errors.New("native inbox approval digest changed")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if e = d.Decode(&p); e != nil {
		return p, e
	}
	if d.Decode(new(any)) != io.EOF || p.Format != "gitcrawl.native-embedding-approval.v1" || !filepath.IsAbs(p.Archive) || filepath.Clean(p.Archive) != p.Archive || p.JournalEpoch == "" || p.JournalGeneration <= 0 {
		return p, errors.New("invalid native inbox approval")
	}
	return p, nil
}

func (a *App) runEmbeddingInbox(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return usageErr(errors.New("embedding-inbox requires enroll, step, or park"))
	}
	verb := args[0]
	if verb != "enroll" && verb != "step" && verb != "park" {
		return usageErr(errors.New("unknown inbox verb"))
	}
	fs := flag.NewFlagSet("embedding-inbox", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	file := fs.String("policy", "", "explicit input")
	sha := fs.String("sha256", "", "independently approved digest")
	limit := fs.Int("limit", 1, "maximum embedding inputs")
	scan := fs.Int("scan", 0, "bounded bootstrap and queue scan (defaults to limit)")
	timeout := fs.Duration("timeout", 15*time.Second, "whole invocation deadline; at most 30s")
	jsonOut := fs.Bool("json", false, "JSON")
	if e := fs.Parse(args[1:]); e != nil {
		return usageErr(e)
	}
	if fs.NArg() != 0 || *limit < 1 || *limit > 128 || *timeout <= 0 || *timeout > 30*time.Second {
		return usageErr(errors.New("unexpected args or out-of-range limit"))
	}
	if *scan == 0 {
		*scan = *limit
	}
	if *scan < *limit || *scan > 128 {
		return usageErr(errors.New("scan must be between limit and 128"))
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	a.applyCommandJSON(*jsonOut)
	p, e := readInboxApproval(*file, *sha)
	if e != nil {
		return e
	}
	// The immutable file nominates an approval. Actual withdrawal is the
	// serialized park of its enrolled digest; use a custody copy if the original is gone.
	p.Policy.ApprovalDigest = *sha
	cfg, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return e
	}
	if cfg.Remote.Enabled() || cfg.DBPath != p.Archive {
		return errors.New("direct local archive/approval mismatch")
	}
	if _, portable, e := portableStoreRoot(ctx, p.Archive); e != nil || portable {
		return errors.New("portable or unknown archive not admitted")
	}
	identity, e := orgArchiveIdentity(p.Archive)
	if e != nil || identity != p.ArchiveIdentity {
		return errors.New("archive identity mismatch")
	}
	s, e := store.OpenReadOnly(ctx, p.Archive)
	if e != nil {
		return e
	}
	if e = s.CheckInboxJournal(ctx, p.JournalEpoch, p.JournalGeneration); e != nil {
		s.Close()
		return e
	}
	var pin orgAuthorityPin
	raw, e := s.AnalyticsState(ctx, orgDispatchPinKey)
	if e == nil {
		e = json.Unmarshal([]byte(raw), &pin)
	}
	s.Close()
	if e != nil || pin.ArchiveIdentity != identity || pin.Contract != orgFenceContract || pin.Dev == "" || pin.Ino == "" {
		return errors.New("existing enrolled dispatch pin required")
	}
	f, e := openOrgReleaseFence(ctx, p.Archive, &pin.orgFencePin)
	if e != nil {
		return e
	}
	defer f.Close()
	if lease, ok := ctx.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease); ok && lease.store != nil {
		if lease.archive != p.Archive || lease.store.Path() != p.Archive || lease.store.DB().Stats().MaxOpenConnections != 1 {
			return errors.New("native model worker lost its single source writer")
		}
		s = lease.store
	} else {
		s, e = store.OpenWritableWithoutMigration(ctx, p.Archive)
		if e != nil {
			return e
		}
		defer s.Close()
	}
	authorize := func(c context.Context, tx *store.Store, policy store.InboxPolicy) error {
		if root, ok := c.Value(nativeManifestGuardKey{}).(func() error); ok {
			if err := root(); err != nil {
				return err
			}
		}
		if budget, _ := c.Value(orgCommitBudgetKey{}).(*orgCommitBudget); budget != nil {
			if e := budget.check(c); e != nil {
				return e
			}
		}
		if policy != p.Policy {
			return errors.New("wrong native policy")
		}
		if _, e := readInboxApproval(*file, *sha); e != nil {
			return e
		}
		live, e := orgArchiveIdentity(p.Archive)
		if e != nil || live != identity {
			return errors.New("archive replaced")
		}
		if e := tx.CheckInboxJournal(c, p.JournalEpoch, p.JournalGeneration); e != nil {
			return e
		}
		if verb == "park" {
			return nil
		}
		if !nativeLeafTime(p.ExpiresAt, nativeStandingLeaf(c, *sha), time.Now()) || !p.Egress || p.Endpoint != openai.ClawRouterNativeBase || policy.Model != "text-embedding-3-large" || policy.Dimensions != 3072 || cfg.OpenAI.EmbedModel != policy.Model || cfg.OpenAI.EmbedDimensions != policy.Dimensions || cfg.EmbeddingBasis != policy.Basis {
			return errors.New("explicit current model-egress approval required")
		}
		if endpoint := strings.TrimRight(embedBaseURL(cfg), "/"); endpoint != p.Endpoint {
			return errors.New("configured embedding endpoint differs from approval")
		}
		g, e := tx.AnalyticsState(c, "org_watch_public_v1:"+strings.SplitN(policy.Repository, "/", 2)[0])
		if e != nil {
			return e
		}
		var grant struct {
			Expires string `json:"expires_at"`
		}
		if json.Unmarshal([]byte(g), &grant) != nil {
			return errors.New("invalid grant")
		}
		until, e := time.Parse(time.RFC3339Nano, grant.Expires)
		if e != nil || !time.Now().Add(4*time.Second).Before(until) {
			return errors.New("grant expires inside dispatch window")
		}
		return nil
	}
	// Do not run schema migration or even seed a cursor before lineage admission.
	if e = authorize(ctx, s, p.Policy); e != nil {
		return e
	}
	if verb != "enroll" {
		check := s.CheckInboxPolicy
		if verb == "park" {
			check = s.CheckParkPolicy
		}
		if e = check(ctx, p.Policy); e != nil {
			return e
		}
	}
	var credential string
	var modelRequests int
	var count int
	seeded := false
	switch verb {
	case "enroll":
		e = f.withInboxDispatch(ctx, func(c context.Context) error { return s.EnrollEmbeddingInbox(c, p.Policy, authorize) })
	case "park":
		e = f.withInboxDispatch(ctx, func(c context.Context) error {
			if e := authorize(c, s, p.Policy); e != nil {
				return e
			}
			return s.ParkEmbeddingInbox(c, p.Policy.RepoID)
		})
	case "step":
		seeded, e = s.SeedEmbeddingInbox(ctx, p.Policy.RepoID, *scan)
		if e == nil {
			count, e = s.DrainEmbeddingInboxWindow(ctx, p.Policy.RepoID, *scan, *limit, store.InboxTransport{Authorize: authorize, Fence: func(c context.Context, fn func(context.Context) error) error {
				if credential == "" {
					token, err := modelCredential(c, cfg, p.Endpoint, true)
					if err != nil {
						return err
					}
					if token.Value == "" {
						return errors.New("missing configured ClawRouter credential")
					}
					credential = token.Value
				}
				return withLiveModelGrant(c, p.Policy, func(live context.Context) error {
					return f.withInboxDispatch(live, func(locked context.Context) error { return f.withInboxPurgeFence(locked, fn) })
				})
			}, EmbedBatch: func(c context.Context, policy store.InboxPolicy, jobs []store.InboxJob) ([][]float64, error) {
				nr := openai.NoRetry()
				transport := inboxRoundTrip(func(r *http.Request) (*http.Response, error) {
					if r.Method != "POST" || r.URL.String() != p.Endpoint+"/embeddings" {
						return nil, errors.New("native provider destination mismatch")
					}
					if _, e := s.RevalidateEmbeddingBatch(c, policy.RepoID, jobs, authorize); e != nil {
						return nil, e
					}
					if e := c.Value(orgCommitBudgetKey{}).(*orgCommitBudget).check(c); e != nil {
						return nil, e
					}
					modelRequests++
					return http.DefaultTransport.RoundTrip(r)
				})
				client := openai.New(openai.Options{APIKey: credential, BaseURL: p.Endpoint, Dimensions: policy.Dimensions, Retry: &nr, HTTPClient: &http.Client{Transport: transport, Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}})
				texts := make([]string, len(jobs))
				for i, job := range jobs {
					texts[i] = job.Text
				}
				return client.Embed(c, policy.Model, texts)
			}})
		}
	}
	if e != nil {
		if modelRequests > 0 {
			return &inboxAttemptError{cause: e, requests: modelRequests, settled: count}
		}
		return e
	}
	return a.writeOutput("embedding-inbox", map[string]any{"action": verb, "repository": p.Policy.Repository, "embedded": count, "provider_requests": modelRequests, "model": p.Policy.Model, "dimensions": p.Policy.Dimensions, "endpoint": p.Endpoint, "bootstrap_complete": seeded}, true)
}

type inboxAttemptError struct {
	cause             error
	requests, settled int
}

func (e *inboxAttemptError) Error() string {
	status := 0
	var wait time.Duration
	var api *openai.APIError
	if errors.As(e.cause, &api) {
		status = api.Status
		wait = api.RetryAfter
	}
	return fmt.Sprintf("native embedding request deferred: provider_requests=%d settled=%d http_status=%d retry_after=%s", e.requests, e.settled, status, wait)
}
func (e *inboxAttemptError) Unwrap() error { return e.cause }
