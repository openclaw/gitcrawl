package cli

import (
	"context"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/openai"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNativeRouterHelperRequiresBoundRouteAndLargeModel(t *testing.T) {
	cfg := config.Default()
	cfg.OpenAI.APIKeyEnv = "FIXTURE_ROUTER_KEY"
	t.Setenv("FIXTURE_ROUTER_KEY", "direct-key-must-be-ignored")
	d := t.TempDir()
	file := filepath.Join(d, "helper")
	proof := filepath.Join(d, "called")
	// No real credential, external credential command or network is used.
	script := "#!/bin/sh\nIFS= read -r line || true\n[ \"$line\" = '{\"protocolVersion\":1,\"ids\":[\"value\"]}' ] || exit 3\ntouch '" + proof + "'\nprintf '%s' '{\"protocolVersion\":1,\"values\":{\"value\":\"clawrouter-live-dummy\"}}'\n"
	if err := os.WriteFile(file, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	cfg.OpenAI.ClawRouterCredentialCommand = file
	cfg.OpenAI.EmbedModel = "text-embedding-3-large"
	cfg.OpenAI.EmbedDimensions = 3072
	if _, err := modelCredential(t.Context(), cfg, "https://api.openai.com/v1", true); err == nil {
		t.Fatal("wrong route admitted")
	}
	cfg.OpenAI.EmbedModel = "text-embedding-3-small"
	if _, err := modelCredential(t.Context(), cfg, openai.ClawRouterNativeBase, true); err == nil {
		t.Fatal("wrong model admitted")
	}
	if _, err := os.Stat(proof); !os.IsNotExist(err) {
		t.Fatal("helper ran before eligibility")
	}
	cfg.OpenAI.EmbedModel = "text-embedding-3-large"
	key, err := modelCredential(t.Context(), cfg, openai.ClawRouterNativeBase, true)
	if err != nil || key.Value != "clawrouter-live-dummy" {
		t.Fatal("expected validated dummy response", err)
	}
}

func TestRouterHelperInheritedOutputDoesNotExtendDeadline(t *testing.T) {
	cfg := config.Default()
	cfg.OpenAI.ClawRouterCredentialCommand = filepath.Join(t.TempDir(), "helper")
	if err := os.WriteFile(cfg.OpenAI.ClawRouterCredentialCommand, []byte("#!/bin/sh\n(/bin/sleep 0.6) &\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer stop()
	start := time.Now()
	if _, err := modelCredential(ctx, cfg, openai.ClawRouterNativeBase, true); err == nil || time.Since(start) > 400*time.Millisecond {
		t.Fatal("helper stdout ownership outlived deadline", err)
	}
}
