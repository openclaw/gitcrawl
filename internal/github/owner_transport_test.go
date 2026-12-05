package github

import "net/http"

// Sealed private tree's org_code_test.go uses this fixture type; its defining
// public app_acquisition_test.go is absent from that tree. Test-only adapter.
type appTestTransportFunc func(*http.Request) (*http.Response, error)

func (f appTestTransportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
