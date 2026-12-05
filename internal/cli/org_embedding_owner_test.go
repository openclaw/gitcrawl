package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/openai"
	"github.com/openclaw/gitcrawl/internal/store"
	"os"
	"path/filepath"
	"testing"
	"time"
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

func TestNativeStandingRootPreservesOrdinaryLeafExpiry(t *testing.T) {
	now := time.Now()
	past := now.Add(-time.Minute).UTC().Format(time.RFC3339Nano)
	for _, tc := range []struct {
		schema, authorization string
		standing, valid       bool
	}{
		{"gitcrawl.studio-source-embedding-policies.v1", "", false, true}, {"gitcrawl.studio-source-embedding-policies.v1", "until-parked", false, false},
		{"gitcrawl.studio-source-embedding-policies.v2", "until-parked", true, true}, {"gitcrawl.studio-source-embedding-policies.v2", "", true, false}, {"other", "until-parked", false, false},
	} {
		s, v := nativePolicySetMode(nativePolicyManifest{Schema: tc.schema, OwnerAuthorization: tc.authorization})
		if s != tc.standing || v != tc.valid {
			t.Fatal(tc, s, v)
		}
	}
	ctx := context.WithValue(t.Context(), nativeStandingApprovalKey{}, "correct")
	if nativeStandingLeaf(ctx, "correct") {
		t.Fatal("unvalidated root renewed a leaf")
	}
	ctx = context.WithValue(ctx, nativeManifestGuardKey{}, func() error { return nil })
	if nativeStandingLeaf(ctx, "other") || !nativeStandingLeaf(ctx, "correct") {
		t.Fatal("wrong scope descriptor admitted")
	}
	if nativeLeafTime(past, false, now) || !nativeLeafTime(past, true, now) || nativeLeafTime("bad", true, now) {
		t.Fatal("invalid standalone or standing horizon")
	}
}

func TestNativeModelBeforeHistoryKeepsActualBudget(t *testing.T) {
	now := time.Now()
	if _, ok := orgModelBeforeHistory(now, time.Time{}); ok {
		t.Fatal("single poll started extra work")
	}
	if _, ok := orgModelBeforeHistory(now, now.Add(orgPrimaryMargin+orgSliceBudget+orgMinTurnWindow+time.Second-time.Nanosecond)); ok {
		t.Fatal("shortened ordinary history")
	}
	for _, spare := range []time.Duration{orgSliceBudget + orgMinTurnWindow + time.Second, 48 * time.Second, 2 * time.Minute} {
		d, ok := orgModelBeforeHistory(now, now.Add(orgPrimaryMargin+spare))
		used := d.Add(-orgPrimaryMargin).Sub(now)
		if !ok || used+time.Second > 12*time.Second || used+time.Second > spare/4 || spare-used-time.Second < orgSliceBudget {
			t.Fatal("wrong cooperative allocation", spare, used)
		}
	}
}

func TestNativeModelEarlyProbeDoesNotWaitForBusySource(t *testing.T) {
	s, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "source.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.DB().SetMaxOpenConns(1)
	held, err := s.DB().Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	now := time.Now()
	outer, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if nativeModelQueuePending(outer, s, now.Add(30*time.Millisecond)) || time.Since(now) > 500*time.Millisecond {
		t.Fatal("early backlog query consumed source history window")
	}
}
