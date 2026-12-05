package openai

import (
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
