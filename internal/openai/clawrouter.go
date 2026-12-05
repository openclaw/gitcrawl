package openai

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// ClawRouterNativeBase hosts OpenAI's native request shape on the selected
// proxy, rather than the provider's direct origin.
const ClawRouterNativeBase = "https://clawrouter.openclaw.ai/v1/native/openai/v1"

type clawRouterTransport struct{ next http.RoundTripper }

func (t clawRouterTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	href := r.URL.String()
	if r.Method != "POST" || href != ClawRouterNativeBase+"/embeddings" {
		return nil, errors.New("ClawRouter credential destination refused")
	}
	resp, err := t.next.RoundTrip(r)
	if err != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp, err
	}
	// The compatibility SDK fills in the requested name when model is absent.
	// Require an actual receiver model before any result can be persisted.
	const maxReply = 128 << 20
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	resp.Body.Close()
	var result struct {
		Model string
		Data  []struct{ Index *int }
	}
	if readErr != nil || len(body) > maxReply || json.Unmarshal(body, &result) != nil || result.Model != "text-embedding-3-large" {
		return nil, errors.New("ClawRouter embedding response model unavailable or mismatched")
	}
	if len(result.Data) > 1 {
		seen := make([]bool, len(result.Data))
		for _, row := range result.Data {
			if row.Index == nil || *row.Index < 0 || *row.Index >= len(seen) || seen[*row.Index] {
				return nil, errors.New("ClawRouter returned ambiguous batch indices")
			}
			seen[*row.Index] = true
		}
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}
