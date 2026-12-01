package remotedelivery

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/openclaw/crawlkit/remote"
)

const ClusterBootstrapScope = "postgres_bootstrap_v1"
const ClusterBootstrapSeedPrefix = "7067626f6f747631" // Hex encoding of pgbootv1.
const ClusterBootstrapCapability = "gitcrawl.cluster-bootstrap-first-only-v1"

var ErrClusterBootstrapContract = errors.New("cluster publisher does not advertise first-publication protection")

type ClusterBootstrapGroup struct {
	Representative int64
	Members        []int64
}

type ClusterBootstrapDelivery struct {
	State  ClusterState
	Pin    string
	Groups []ClusterBootstrapGroup
	plan   *remote.GitHubSeedPlan
	bundle ClusterBundle
}

// InspectClusterBootstrap verifies the closed seed format and inventory before
// giving the caller the pin and positive memberships to compare to its draft.
// The exact request bytes remain owned by the caller and must stay immutable.
func InspectClusterBootstrap(ctx context.Context, bundle ClusterBundle, limits ClusterStageLimits) (ClusterBootstrapDelivery, error) {
	var out ClusterBootstrapDelivery
	state, err := inspectClusterBundle(ctx, bundle, limits)
	if err != nil {
		return out, err
	}
	if !strings.HasPrefix(state.SeedID, ClusterBootstrapSeedPrefix) {
		return out, ErrClusterOutbox
	}
	plan, err := remote.DecodeGitHubSeedManifest(bundle.Manifest)
	if err != nil {
		return out, ErrClusterOutbox
	}
	groups := make(map[int64]int)
	threads := make(map[int64]bool)
	assigned := make(map[int64]bool)
	// First read every group's declared representative, then rows referencing it.
	// Manifest table order need not place the groups before memberships.
	var memberships [][2]int64
	var groupSizes []int64
	for _, body := range bundle.Chunks {
		if err := ctx.Err(); err != nil {
			return ClusterBootstrapDelivery{}, err
		}
		chunk, err := plan.ValidateChunk(body)
		if err != nil {
			return ClusterBootstrapDelivery{}, ErrClusterOutbox
		}
		for _, change := range chunk.Changes {
			text := func(index int) string {
				if v := change.Row[index].Value; v != nil {
					return *v
				}
				return ""
			}
			integer := func(index int) int64 { n, _ := strconv.ParseInt(text(index), 10, 64); return n }
			switch change.Table {
			case "selection":
				if text(5) != ClusterBootstrapScope || text(8) != ClusterBootstrapScope || !strings.HasPrefix(text(10), "pg-gitcrawl-current-v1:") ||
					text(12) != "0" || text(13) != "0" || text(14) != "0" || text(16) != "" {
					return ClusterBootstrapDelivery{}, ErrClusterOutbox
				}
				out.Pin = text(10)
			case "groups":
				if integer(3) <= 0 || text(1) != "active" || text(2) != "" || integer(5) != 0 {
					return ClusterBootstrapDelivery{}, ErrClusterOutbox
				}
				groups[integer(0)] = len(out.Groups)
				out.Groups = append(out.Groups, ClusterBootstrapGroup{Representative: integer(3)})
				groupSizes = append(groupSizes, integer(4))
			case "members":
				if text(2) != "active" || assigned[integer(1)] {
					return ClusterBootstrapDelivery{}, ErrClusterOutbox
				}
				assigned[integer(1)] = true
				memberships = append(memberships, [2]int64{integer(0), integer(1)})
			case "threads":
				if text(3) != "open" {
					return ClusterBootstrapDelivery{}, ErrClusterOutbox
				}
				threads[integer(0)] = true
			}
		}
	}
	if out.Pin == "" || len(out.Groups) == 0 || len(assigned) != len(threads) {
		return ClusterBootstrapDelivery{}, ErrClusterOutbox
	}
	for _, pair := range memberships {
		index, ok := groups[pair[0]]
		if !ok || !threads[pair[1]] {
			return ClusterBootstrapDelivery{}, ErrClusterOutbox
		}
		out.Groups[index].Members = append(out.Groups[index].Members, pair[1])
	}
	for i, group := range out.Groups {
		if int64(len(group.Members)) != groupSizes[i] || !slices.Contains(group.Members, group.Representative) {
			return ClusterBootstrapDelivery{}, ErrClusterOutbox
		}
	}
	out.State, out.plan, out.bundle = state, plan, bundle
	return out, nil
}

// Deliver sends the exact approved requests once, in order. The receiver's
// durable replay receipts are the checkpoint. Repeat the same full bundle after
// an uncertain response. This invocation never retries an uncertain write.
func (d ClusterBootstrapDelivery) Deliver(ctx context.Context, origin string, token remote.TokenProvider, client *http.Client, maxParts int) (result DeliveryResult, err error) {
	defer func() {
		if !errors.Is(err, ErrClusterBootstrapContract) {
			err = clusterDeliveryError(err)
		}
	}()
	if _, ok := ctx.Deadline(); !ok || d.plan == nil || maxParts < d.State.PartCount {
		return result, ErrClusterOutbox
	}
	transport := http.Client{}
	if client != nil {
		transport = *client
	}
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	reader, err := remote.NewClient(remote.Options{Endpoint: origin, HTTPClient: &transport})
	if err != nil {
		return result, err
	}
	contract, err := reader.Contract(ctx)
	if err != nil {
		return result, err
	}
	if !clusterBootstrapContract(contract) {
		return result, ErrClusterBootstrapContract
	}
	if token == nil {
		return result, remote.ErrMissingToken
	}
	publisher, err := remote.NewClient(remote.Options{Endpoint: origin, TokenProvider: token, HTTPClient: &transport})
	if err != nil {
		return result, err
	}
	parts := append([][]byte{d.bundle.Manifest}, d.bundle.Chunks...)
	parts = append(parts, d.bundle.Complete)
	for i, body := range parts {
		var receipt remote.SeedReceipt
		archive := d.State.Registration.Archive
		switch i {
		case 0:
			receipt, err = publisher.BeginGitHubSeed(ctx, archive, d.plan, body)
		case len(parts) - 1:
			receipt, err = publisher.CompleteGitHubSeed(ctx, archive, d.plan, body)
		default:
			receipt, err = publisher.ApplyGitHubSeedChunk(ctx, archive, d.plan, body)
		}
		if err != nil {
			return result, err
		}
		if !clusterReceiptMatches(d.State, i, privateSeedHash(body), receipt, 1) {
			return result, ErrClusterOutbox
		}
		result.Receipts++
	}
	result.Complete = true
	return result, nil
}

func clusterBootstrapContract(c remote.Contract) bool {
	if c.ProtocolVersion != remote.ProtocolVersion || c.Service != "crawl-gitcrawl-clusters" {
		return false
	}
	if !slices.ContainsFunc(c.Apps, func(app remote.AppSpec) bool {
		return app.App == "gitcrawl" && slices.Contains(app.Capabilities, ClusterBootstrapCapability)
	}) {
		return false
	}
	for _, path := range []string{remote.GitHubSeedsRoute, remote.GitHubSeedChunksRoute, remote.GitHubSeedCompleteRoute} {
		if !slices.ContainsFunc(c.Routes, func(route remote.RouteSpec) bool {
			return route.Method == "POST" && route.Path == path && route.Auth == remote.AuthPublisher
		}) {
			return false
		}
	}
	return true
}
