package cli

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"strconv"
	"strings"
)

// Local graph computation does not need a provider credential. A configured
// native manifest must still name this physical archive, leaf and enrollment.
func (a *App) verifyClusterDescriptor(ctx context.Context, st *store.Store, cfg config.Config, rid int64, archiveID string) error {
	if cfg.OpenAI.NativeInboxManifest == "" {
		return nil
	}
	latest, e := config.LoadRuntime(a.configPath)
	if e != nil {
		return e
	}
	if latest.DBPath != cfg.DBPath || latest.OpenAI.NativeInboxManifest != cfg.OpenAI.NativeInboxManifest || latest.OpenAI.NativeInboxManifestSHA256 != cfg.OpenAI.NativeInboxManifestSHA256 {
		return errors.New("native cluster policy configuration changed")
	}
	raw, e := st.AnalyticsState(ctx, "native_embed_inbox_v1:p:"+strconv.FormatInt(rid, 10))
	if e != nil {
		return e
	}
	var en struct {
		Policy            store.InboxPolicy
		JournalEpoch      string
		JournalGeneration int64
	}
	if json.Unmarshal([]byte(raw), &en) != nil || en.Policy.RepoID != rid {
		return errors.New("missing native cluster descriptor binding")
	}
	org, _, ok := strings.Cut(en.Policy.Repository, "/")
	oid, e := strconv.ParseInt(en.Policy.OrgID, 10, 64)
	if !ok || e != nil {
		return errors.New("invalid cluster source owner")
	}
	root, e := orgPolicySet(cfg, &orgWatch{org: org, orgID: oid, archiveIdentity: archiveID})
	if e != nil {
		return e
	}
	for _, entry := range root.Entries {
		if entry.ID != en.Policy.ProviderID {
			continue
		}
		if entry.Repository != en.Policy.Repository || entry.Node != en.Policy.NodeID || entry.SHA256 != en.Policy.ApprovalDigest {
			return errors.New("cluster source leaf is not the enrolled repository")
		}
		leaf, e := readInboxApproval(filepath.Join(filepath.Dir(cfg.OpenAI.NativeInboxManifest), entry.ID+".json"), entry.SHA256)
		normalized := leaf.Policy
		normalized.ApprovalDigest = entry.SHA256
		if e != nil || !rootPolicyMatches(root, leaf, entry) || leaf.Archive != cfg.DBPath || normalized != en.Policy || root.Epoch != en.JournalEpoch || root.Generation != en.JournalGeneration {
			return errors.New("cluster source descriptor does not match the current archive")
		}
		return nil
	}
	return errors.New("native cluster repository is absent from the configured manifest")
}
