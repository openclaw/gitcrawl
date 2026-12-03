package cli

import (
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

func orgHydrationAtKnownFloor(c *gh.Client) bool {
	return c.OrgExpansionAtKnownFloor(time.Now())
}
