package openai

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestNativeSummaryReceiverSeparateFromEmbeddingRoute(t *testing.T) {
	for _, tc := range []struct {
		path, request, response string
		want                    bool
	}{
		{"/responses", `{"model":"gpt-5.4","store":false}`, `{"model":"gpt-5.4-2026-03-05","status":"completed"}`, true},
		{"/responses", `{"model":"gpt-5.4","store":false}`, `{"model":"gpt-5.4-mini","status":"completed"}`, false},
		{"/responses", `{"model":"gpt-5.4","store":false}`, `{"model":"gpt-5.4","status":"incomplete"}`, false},
		{"/responses", `{"model":"gpt-5.4","store":true}`, `{}`, false},
		{"/embeddings", `{"model":"text-embedding-3-large","store":false}`, `{}`, false},
	} {
		r, _ := http.NewRequest("POST", ClawRouterNativeBase+tc.path, strings.NewReader(tc.request))
		var req struct {
			Model string
			Store bool
		}
		if json.Unmarshal([]byte(tc.request), &req) != nil {
			t.Fatal("bad fixture")
		}
		encoded := []byte(tc.request)
		r = r.WithContext(context.WithValue(r.Context(), nativeSummaryRequestKey{}, nativeSummaryBinding{serialized: encoded, Model: req.Model, Store: req.Store, Bytes: int64(len(encoded)), SHA: sha256.Sum256(encoded)}))
		tr := clawRouterSummaryTransport{model: "gpt-5.4", next: proxyCheck(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.response))}, nil
		})}
		resp, e := tr.RoundTrip(r)
		if resp != nil {
			resp.Body.Close()
		}
		if (e == nil) != tc.want {
			t.Fatal(tc.path, tc.want, e)
		}
	}
}
