package github

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAvailabilityConfirmsIssueAccessWithSameCredential(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		rotate bool
	}{
		{"issue only", 200, false}, {"lost issue access", 404, false}, {"forbidden", 403, false}, {"rate limited", 429, false}, {"changed credential", 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/o/r/issues/5":
					http.NotFound(w, r)
				case "/repos/o/r/issues":
					if r.URL.Query().Get("per_page") != "1" || tc.rotate {
						t.Errorf("unexpected confirmation: %s", r.URL)
					}
					w.WriteHeader(tc.status)
					fmt.Fprint(w, "[]")
				default:
					t.Errorf("unexpected request: %s", r.URL)
				}
			}))
			defer server.Close()
			requests := 0
			client := New(Options{BaseURL: server.URL, TokenProvider: func(context.Context) (string, error) {
				requests++
				if tc.rotate && requests > 1 {
					return "other-fixture", nil
				}
				return "fixture", nil
			}})
			_, err := client.ProbeIssue(t.Context(), "o", "r", 5, nil)
			if err == nil {
				t.Fatal("missing 404")
			}
			_, classified := err.(*RequestError)
			if classified != (tc.status == 200 && !tc.rotate) {
				t.Fatalf("unexpected classification: %v", err)
			}
		})
	}
}
