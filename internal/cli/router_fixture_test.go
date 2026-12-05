package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"

	"github.com/openclaw/gitcrawl/internal/openai"
)

// These tests retain their two-coordinate ranking oracle. Only test transport
// maps the exact proxy POST to a loopback server and pads its response vectors.
func interceptRouterEmbeddings(t *testing.T, local string) {
	t.Helper()
	target, err := url.Parse(local)
	if err != nil || target.Hostname() != "127.0.0.1" {
		t.Fatal("expected local fixture")
	}
	previous := http.DefaultTransport
	legacy := os.Getenv("OPENAI_API_KEY")
	t.Setenv("OPENAI_API_KEY", "clawrouter-live-entrypoint-fixture")
	t.Setenv("GITCRAWL_EMBED_BASE_URL", openai.ClawRouterNativeBase)
	http.DefaultTransport = inboxTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != openai.ClawRouterNativeBase+"/embeddings" {
			if r.URL.Hostname() == "127.0.0.1" {
				return previous.RoundTrip(r)
			}
			return nil, fmt.Errorf("unexpected nonfixture target")
		}
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer clawrouter-live-entrypoint-fixture" {
			return nil, fmt.Errorf("unexpected fixture credential")
		}
		c := r.Clone(r.Context())
		u := *c.URL
		u.Scheme = target.Scheme
		u.Host = target.Host
		u.Path = "/embeddings"
		c.URL = &u
		c.Host = target.Host
		c.Header.Set("Authorization", "Bearer "+legacy)
		response, err := previous.RoundTrip(c)
		if err != nil || response.StatusCode < 200 || response.StatusCode >= 300 {
			return response, err
		}
		b, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil {
			return nil, err
		}
		var doc map[string]any
		if err = json.Unmarshal(b, &doc); err != nil {
			return nil, err
		}
		doc["model"] = "text-embedding-3-large"
		if entries, ok := doc["data"].([]any); ok {
			for _, v := range entries {
				m, ok := v.(map[string]any)
				if !ok {
					continue
				}
				a, ok := m["embedding"].([]any)
				if !ok || len(a) > 3072 {
					continue
				}
				vector := make([]float64, 3072)
				for i, n := range a {
					if f, ok := n.(float64); ok {
						vector[i] = f
					}
				}
				m["embedding"] = vector
			}
		}
		b, err = json.Marshal(doc)
		if err != nil {
			return nil, err
		}
		response.Body = io.NopCloser(bytes.NewReader(b))
		response.ContentLength = int64(len(b))
		response.Header.Del("Content-Length")
		return response, nil
	})
	t.Cleanup(func() { http.DefaultTransport = previous })
}
