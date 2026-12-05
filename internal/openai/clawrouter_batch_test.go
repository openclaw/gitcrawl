package openai

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestRouterBatchRequiresReceiverIndices(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows []string
		ok   bool
	}{
		{"reverse", []string{`"index":1,`, `"index":0,`}, true},
		{"missing", []string{"", `"index":1,`}, false},
		{"null", []string{`"index":null,`, `"index":1,`}, false},
		{"duplicate", []string{`"index":0,`, `"index":0,`}, false},
		{"out-of-range", []string{`"index":2,`, `"index":0,`}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []string{}
			for i, index := range tc.rows {
				vector := make([]float64, 3072)
				vector[0] = float64(i + 1)
				b, _ := json.Marshal(vector)
				rows = append(rows, "{"+index+`"embedding":`+string(b)+"}")
			}
			httpClient := &http.Client{Transport: proxyCheck(func(r *http.Request) (*http.Response, error) {
				body := fmt.Sprintf(`{"model":"text-embedding-3-large","data":[%s]}`, strings.Join(rows, ","))
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			nr := NoRetry()
			client := New(Options{APIKey: "clawrouter-live-fixture", BaseURL: ClawRouterNativeBase, Dimensions: 3072, HTTPClient: httpClient, Retry: &nr})
			vs, err := client.Embed(context.Background(), "text-embedding-3-large", []string{"alpha", "beta"})
			if (err == nil) != tc.ok {
				t.Fatal(err)
			}
			if tc.ok && (len(vs) != 2 || vs[0][0] != 2 || vs[1][0] != 1) {
				t.Fatal("vectors did not follow receiver input indices")
			}
		})
	}
}
