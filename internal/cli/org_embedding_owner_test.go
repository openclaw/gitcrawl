package cli

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/openai"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeModelPolicySetScope(t *testing.T) {
	f := filepath.Join(t.TempDir(), "policies.json")
	cfg := config.Default()
	cfg.OpenAI.NativeInboxManifest = f
	w := &orgWatch{org: "fixture", orgID: 7, archiveIdentity: "archive"}
	m := nativePolicyManifest{Schema: "gitcrawl.studio-source-embedding-policies.v1", OrgID: "7", Archive: "archive", Epoch: "epoch", Generation: 5, Endpoint: openai.ClawRouterNativeBase, Model: "text-embedding-3-large", Dimensions: 3072, Entries: []nativePolicyEntry{{ID: "2", Repository: "fixture/peer", Node: "node", SHA256: fmt.Sprintf("%064d", 0)}}}
	save := func() {
		b, _ := json.Marshal(m)
		if err := os.WriteFile(f, b, 0600); err != nil {
			t.Fatal(err)
		}
		cfg.OpenAI.NativeInboxManifestSHA256 = fmt.Sprintf("%x", sha256.Sum256(b))
	}
	save()
	if _, e := orgPolicySet(cfg, w); e != nil {
		t.Fatal(e)
	}
	m.Entries = append(m.Entries, m.Entries[0])
	save()
	if _, e := orgPolicySet(cfg, w); e == nil {
		t.Fatal("duplicate policy owner")
	}
	m.Entries = m.Entries[:1]
	m.Endpoint = "https://api.openai.com/v1"
	save()
	if _, e := orgPolicySet(cfg, w); e == nil {
		t.Fatal("direct provider admission")
	}
}
