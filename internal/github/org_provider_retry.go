package github

import "time"

// OrgProviderRetryAt returns scheduling evidence from provider responses only.
// A local flagship reserve may accompany a real throttle in joined lane errors;
// neither mask the provider response nor publish the local reserve's reset.
func OrgProviderRetryAt(err error, now time.Time) time.Time {
	if err == errOrgGraphQLRateLimited {
		return OrgRetryAt(err, now)
	}
	switch e := err.(type) {
	case *finiteProviderRetry:
		return e.until
	case *RequestError:
		return OrgRetryAt(err, now)
	case interface{ Unwrap() []error }:
		var latest time.Time
		for _, child := range e.Unwrap() {
			if at := OrgProviderRetryAt(child, now); at.After(latest) {
				latest = at
			}
		}
		return latest
	case interface{ Unwrap() error }:
		return OrgProviderRetryAt(e.Unwrap(), now)
	default:
		return time.Time{}
	}
}
