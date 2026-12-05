package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/openai"
)

// The helper sends its credential only to the model-using process. It is
// never materialized in the calling shell, config, logs or command arguments.
func modelCredential(ctx context.Context, cfg config.Config, base string, embedding bool) (config.TokenResolution, error) {
	if !embedding || strings.TrimRight(base, "/") != openai.ClawRouterNativeBase || cfg.OpenAI.EmbedModel != "text-embedding-3-large" || cfg.OpenAI.EmbedDimensions != 3072 {
		return config.TokenResolution{}, errors.New("embedding requires ClawRouter text-embedding-3-large at 3072 dimensions")
	}
	return studioModelCredential(ctx, cfg)
}

func studioModelCredential(ctx context.Context, cfg config.Config) (config.TokenResolution, error) {
	cmdPath := cfg.OpenAI.ClawRouterCredentialCommand
	if cmdPath == "" {
		v := config.ResolveOpenAIKey(cfg)
		if v.Value != "" && !strings.HasPrefix(strings.TrimSpace(v.Value), "clawrouter-live-") {
			return config.TokenResolution{}, errors.New("expected a ClawRouter embedding credential")
		}
		return v, nil
	}
	// An explicitly configured Studio helper is authoritative for embeddings.
	// Ignore ambient credentials, including a direct OpenAI key.
	if !filepath.IsAbs(cmdPath) {
		return config.TokenResolution{}, errors.New("absolute ClawRouter credential helper required")
	}
	st, err := os.Lstat(cmdPath)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0022 != 0 {
		return config.TokenResolution{}, errors.New("invalid ClawRouter credential helper")
	}
	limited, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	cmd := exec.CommandContext(limited, cmdPath)
	cmd.WaitDelay = time.Second
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "TMPDIR=" + os.TempDir()}
	cmd.Stdin = strings.NewReader(`{"protocolVersion":1,"ids":["value"]}`)
	pipe, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return config.TokenResolution{}, errors.New("ClawRouter credential helper could not start")
	}
	closeOnCancel := context.AfterFunc(limited, func() { _ = pipe.Close() })
	defer closeOnCancel()
	out, err := io.ReadAll(io.LimitReader(pipe, 16385))
	if err != nil || len(out) > 16384 {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		clear(out)
		return config.TokenResolution{}, errors.New("invalid ClawRouter credential output")
	}
	if err = cmd.Wait(); err != nil {
		clear(out)
		return config.TokenResolution{}, errors.New("ClawRouter credential unavailable")
	}
	defer clear(out)
	var response struct {
		ProtocolVersion int
		Values          map[string]string
	}
	if json.NewDecoder(bytes.NewReader(out)).Decode(&response) != nil || response.ProtocolVersion != 1 || len(response.Values) != 1 || !strings.HasPrefix(response.Values["value"], "clawrouter-live-") {
		return config.TokenResolution{}, errors.New("unexpected ClawRouter credential response")
	}
	return config.TokenResolution{Value: response.Values["value"], Source: "ClawRouter credential command"}, nil
}
