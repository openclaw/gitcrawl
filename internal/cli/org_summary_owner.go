package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/openai"
	"github.com/openclaw/gitcrawl/internal/store"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type nativeSummaryOwner struct {
	app      *App
	source   *store.Store
	cfg      config.Config
	profile  store.OrgSummaryProfile
	orgID    int64
	identity string
	entry    nativePolicyEntry
	leaf     inboxApproval
	fence    *orgReleaseFence
}

func (a *App) sourceSummaryOwner(ctx context.Context, s *store.Store, cfg config.Config, repoID int64) (*nativeSummaryOwner, error) {
	if cfg.Remote.Enabled() || cfg.OpenAI.ClawRouterCredentialCommand == "" || cfg.OpenAI.NativeInboxManifest == "" || cfg.OpenAI.SummaryModel != "gpt-5.4" || cfg.OpenAI.SummaryBaseURL != openai.ClawRouterNativeBase {
		return nil, errors.New("enrolled native summary profile required")
	}
	if _, portable, e := portableStoreRoot(ctx, cfg.DBPath); e != nil || portable {
		return nil, errors.New("native summary requires the local source")
	}
	identity, e := orgArchiveIdentity(cfg.DBPath)
	if e != nil {
		return nil, e
	}
	state, e := s.AnalyticsState(ctx, fmt.Sprintf("native_embed_inbox_v1:p:%d", repoID))
	if e != nil {
		return nil, e
	}
	var en struct{ Policy store.InboxPolicy }
	if json.Unmarshal([]byte(state), &en) != nil || en.Policy.RepoID != repoID {
		return nil, errors.New("native summary scope is not active")
	}
	orgID, e := strconv.ParseInt(en.Policy.OrgID, 10, 64)
	if e != nil {
		return nil, e
	}
	o := &nativeSummaryOwner{app: a, source: s, cfg: cfg, orgID: orgID, identity: identity, profile: store.OrgSummaryProfile{Policy: en.Policy, Model: cfg.OpenAI.SummaryModel}}
	m, e := o.root()
	if e != nil {
		return nil, e
	}
	for _, entry := range m.Entries {
		if entry.ID == en.Policy.ProviderID && entry.Repository == en.Policy.Repository && entry.Node == en.Policy.NodeID && entry.SHA256 == en.Policy.ApprovalDigest {
			o.entry = entry
			break
		}
	}
	if o.entry.ID == "" {
		return nil, errors.New("native summary descriptor is not in the signed root")
	}
	p, e := readInboxApproval(filepath.Join(filepath.Dir(cfg.OpenAI.NativeInboxManifest), o.entry.ID+".json"), o.entry.SHA256)
	if e != nil || !rootPolicyMatches(m, p, o.entry) || p.Archive != cfg.DBPath {
		return nil, errors.New("native summary leaf is not bound to the live source")
	}
	o.leaf = p
	var pin orgAuthorityPin
	raw, e := s.AnalyticsState(ctx, orgDispatchPinKey)
	if e != nil || json.Unmarshal([]byte(raw), &pin) != nil || pin.ArchiveIdentity != identity || pin.Contract != orgFenceContract || pin.Dev == "" || pin.Ino == "" {
		return nil, errors.New("native summary archive dispatch pin required")
	}
	o.fence, e = openOrgReleaseFence(ctx, cfg.DBPath, &pin.orgFencePin)
	if e != nil {
		return nil, e
	}
	return o, nil
}
func (o *nativeSummaryOwner) root() (nativePolicyManifest, error) {
	cfg, e := config.LoadRuntime(o.app.configPath)
	if e != nil {
		return nativePolicyManifest{}, e
	}
	if cfg.DBPath != o.cfg.DBPath || cfg.OpenAI.NativeInboxManifest != o.cfg.OpenAI.NativeInboxManifest || cfg.OpenAI.NativeInboxManifestSHA256 != o.cfg.OpenAI.NativeInboxManifestSHA256 || cfg.OpenAI.ClawRouterCredentialCommand != o.cfg.OpenAI.ClawRouterCredentialCommand || cfg.OpenAI.SummaryModel != o.profile.Model || cfg.OpenAI.SummaryBaseURL != openai.ClawRouterNativeBase {
		return nativePolicyManifest{}, errors.New("native summary profile changed")
	}
	org, _, _ := strings.Cut(o.profile.Policy.Repository, "/")
	m, e := orgPolicySet(cfg, &orgWatch{org: org, orgID: o.orgID, archiveIdentity: o.identity})
	if e != nil || m.SummaryModel != o.profile.Model || m.SummaryEndpoint != openai.ClawRouterNativeBase+"/responses" {
		return m, errors.New("ordinary text generation is not in the current native source authorization")
	}
	return m, nil
}
func (o *nativeSummaryOwner) authorize(ctx context.Context, tx *store.Store, policy store.InboxPolicy) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	_, ordinary := ctx.Value(nativeLiveModelKey{}).(*orgWatch)
	if !nativeLeafTime(o.leaf.ExpiresAt, ordinary, time.Now()) {
		return errors.New("expired independent native summary descriptor")
	}
	if policy != o.profile.Policy {
		return errors.New("wrong native summary scope")
	}
	m, e := o.root()
	if e != nil {
		return e
	}
	p, e := readInboxApproval(filepath.Join(filepath.Dir(o.cfg.OpenAI.NativeInboxManifest), o.entry.ID+".json"), o.entry.SHA256)
	if e != nil || p != o.leaf || !rootPolicyMatches(m, p, o.entry) {
		return errors.New("native summary input authority changed")
	}
	id, e := orgArchiveIdentity(o.cfg.DBPath)
	if e != nil || id != o.identity {
		return errors.New("summary source archive identity changed")
	}
	if e = tx.CheckInboxJournal(ctx, m.Epoch, m.Generation); e != nil {
		return e
	}
	b, e := tx.AnalyticsState(ctx, "org_watch_public_v1:"+strings.SplitN(policy.Repository, "/", 2)[0])
	if e != nil {
		return e
	}
	var g struct {
		Expires string `json:"expires_at"`
	}
	if json.Unmarshal([]byte(b), &g) != nil {
		return errors.New("invalid native summary grant")
	}
	expiry, e := time.Parse(time.RFC3339Nano, g.Expires)
	if e != nil || !time.Now().Add(4*time.Second).Before(expiry) {
		return errors.New("native source grant expires inside summary dispatch")
	}
	if budget, _ := ctx.Value(orgCommitBudgetKey{}).(*orgCommitBudget); budget != nil {
		return budget.check(ctx)
	}
	return nil
}
func (o *nativeSummaryOwner) guard(ctx context.Context, fn func(context.Context) error) error {
	return withLiveModelGrant(ctx, o.profile.Policy, func(live context.Context) error {
		return o.fence.withInboxDispatch(live, func(bound context.Context) error { return o.fence.withInboxPurgeFence(bound, fn) })
	})
}

type sourceSummaryResult struct {
	Repository string `json:"repository"`
	Number     int    `json:"number"`
	Revision   int64  `json:"revision_id,omitempty"`
	Model      string `json:"model"`
	State      string `json:"status"`
	Requests   int    `json:"provider_requests"`
	InputHash  string `json:"input_hash,omitempty"`
	OutputHash string `json:"output_hash,omitempty"`
}

func (o *nativeSummaryOwner) one(ctx context.Context, number int, force bool) (result sourceSummaryResult, err error) {
	p := o.profile
	result = sourceSummaryResult{Repository: p.Policy.Repository, Number: number, Model: p.Model}
	readCtx := ctx
	if w, ok := ctx.Value(nativeLiveModelKey{}).(*orgWatch); ok {
		window, valid := w.nativeModelWindow()
		if !valid {
			return result, errNativeModelWindow
		}
		readCtx = context.WithValue(window.ctx, nativeLiveModelKey{}, w)
	}
	sel, e := o.source.SelectOrgSummary(readCtx, p, number, o.authorize)
	if e != nil {
		return result, e
	}
	result.State = sel.Status
	result.Revision = sel.Task.RevisionID
	result.InputHash = sel.Task.InputHash
	if sel.Status != "ready" && !(force && sel.Status == "reused") {
		return result, nil
	}
	if e = o.cooldown(readCtx); e != nil {
		return result, e
	}
	token, e := studioModelCredential(readCtx, o.cfg)
	if e != nil || token.Value == "" {
		return result, errors.New("configured Studio Responses credential unavailable")
	}
	var nonce [16]byte
	if _, e = rand.Read(nonce[:]); e != nil {
		return result, e
	}
	claim := hex.EncodeToString(nonce[:])
	tr := sourceSummaryTransport{dial: nativeSummaryTLS, attempted: func() { result.Requests++ }, fence: o.guard, validate: func(b context.Context) error {
		if e := o.cooldown(b); e != nil {
			return e
		}
		return o.source.ClaimOrgSummary(b, p, sel, claim, force, o.authorize)
	}}

	retry := openai.NoRetry()
	client := openai.New(openai.Options{APIKey: token.Value, BaseURL: openai.ClawRouterNativeBase, NativeSummaryModel: p.Model, Retry: &retry, HTTPClient: &http.Client{Transport: tr, Timeout: 45 * time.Second}})
	keyText, e := client.Summarize(ctx, p.Model, keySummaryInstructions, summaryInput(sel.Task))
	if e != nil {
		if errors.Is(e, store.ErrOrgSummaryInFlight) {
			result.State = "in_flight"
			return result, nil
		}
		if api := openai.AsAPIError(e); result.Requests > 0 && api != nil && (api.Status == http.StatusRequestEntityTooLarge || (api.Status == http.StatusBadRequest || api.Status == http.StatusUnprocessableEntity) && (api.Code == "context_length_exceeded" || api.Code == "input_too_long" || api.Code == "string_above_max_length")) {
			save, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			if err := o.source.RecordOrgSummaryLimit(save, p, sel, claim); err != nil {
				return result, err
			}
			result.State = "provider_input_limit"
			return result, nil
		}
		if result.Requests > 0 {
			o.holdProvider(ctx, e)
		}
		if result.Requests == 0 {
			c, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = o.source.ReleaseOrgSummaryClaim(c, p, number, claim)
			stop()
		}
		return result, e
	}
	// Retain an acknowledged generation while another in-process model dispatch
	// owns the short fence or the next true primary-safe window has not opened.
	for {
		e = o.guard(ctx, func(b context.Context) error {
			saved, err := o.source.SettleOrgSummary(b, p, sel.Task, sel.EnrollmentEpoch, claim, keyText, force, o.authorize)
			if err == nil {
				if saved {
					result.State = "summarized"
					result.OutputHash = store.StableHash(keyText)
				} else {
					result.State = "reused"
				}
			}
			return err
		})
		if !errors.Is(e, errNativeInboxDispatchBusy) && !errors.Is(e, errNativeModelWindow) {
			break
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return result, ctx.Err()
		case <-timer.C:
		}
	}

	return result, e
}
