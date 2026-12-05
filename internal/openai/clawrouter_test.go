package openai

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type proxyCheck func(*http.Request) (*http.Response, error)

func (f proxyCheck) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestRouterCredentialCannotReachDirectOrRedirectedDestinations(t *testing.T) {
	noRetry := NoRetry()
	calls := 0
	client := &http.Client{Transport: proxyCheck(func(r *http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("fixture transport reached")
	})}
	for _, base := range []string{"https://api.openai.com/v1", "https://example.invalid", "https://clawrouter.openclaw.ai/v1/other"} {
		c := New(Options{APIKey: "  clawrouter-live-dummy  ", BaseURL: base, Dimensions: 3072, HTTPClient: client, Retry: &noRetry})
		_, err := c.Embed(context.Background(), "text-embedding-3-large", []string{"fixture"})
		if err == nil || calls != 0 {
			t.Fatal("wrong recipient accepted", calls, err)
		}
	}
	c := New(Options{APIKey: "  clawrouter-live-dummy  ", BaseURL: ClawRouterNativeBase, Dimensions: 3072, HTTPClient: client, Retry: &noRetry})
	_, err := c.Embed(t.Context(), "text-embedding-3-large", []string{"fixture"})
	if err == nil || calls != 1 {
		t.Fatal("selected proxy not exercised", calls, err)
	}
	if c.httpClient.CheckRedirect == nil || c.httpClient.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("redirect allowed")
	}
}

func TestRouterResponseModelAndDimensionsVerified(t *testing.T) {
	nr := NoRetry()
	for _, body := range []string{`{"data":[{"index":0,"embedding":[0.1]}]}`, `{"model":"text-embedding-3-small","data":[{"index":0,"embedding":[0.1]}]}`, `{"model":"text-embedding-3-large","data":[{"index":0,"embedding":[0.1]}]}`} {
		h := &http.Client{Transport: proxyCheck(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		c := New(Options{APIKey: "clawrouter-live-dummy", BaseURL: ClawRouterNativeBase, Dimensions: 3072, HTTPClient: h, Retry: &nr})
		if v, err := c.Embed(t.Context(), "text-embedding-3-large", []string{"fixture"}); err == nil || len(v) != 0 {
			t.Fatal("unverified response accepted", err)
		}
	}
}

func TestWrongRouterRequestNeverDispatches(t *testing.T) {
	nr := NoRetry()
	hits := 0
	h := &http.Client{Transport: proxyCheck(func(*http.Request) (*http.Response, error) { hits++; return nil, errors.New("unexpected") })}
	for _, c := range []struct {
		model string
		dims  int
	}{{"text-embedding-3-small", 3072}, {"text-embedding-3-large", 1024}} {
		client := New(Options{APIKey: "clawrouter-live-fixture", BaseURL: ClawRouterNativeBase, Dimensions: c.dims, HTTPClient: h, Retry: &nr})
		if _, err := client.Embed(t.Context(), c.model, []string{"sample"}); err == nil || hits != 0 {
			t.Fatal("wrong request reached transport")
		}
	}
}
