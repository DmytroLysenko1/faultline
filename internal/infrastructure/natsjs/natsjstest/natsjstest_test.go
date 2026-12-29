package natsjstest_test

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	threeNodes   = 3
	sixNodes     = 6
	hub          = 0
	placedStream = "PLACED"
)

func TestARandomPortClusterFormsAndARestartedHubRejoins(t *testing.T) {
	cluster := natsjstest.Start(t, threeNodes)
	difftest.Assert(t, "running nodes", threeNodes, len(cluster.URLs()))
	routeAddress := cluster.Servers[hub].ClusterAddr().String()

	cluster.Stop(hub)
	cluster.Restart(hub)

	restarted := cluster.Servers[hub]
	difftest.Assert(t, "route address of the restarted hub", routeAddress, restarted.ClusterAddr().String())
	waittest.Eventually(t, "a route from the restarted hub to every other node", func() bool {
		return restarted.NumRoutes() >= threeNodes-1
	})
	cluster.AwaitLeader()
}

func TestANodeAfterTheThirdStartsOnlyUnderALeaderOfEveryNode(t *testing.T) {
	var hubOptions *server.Options
	started := 0

	natsjstest.Start(t, sixNodes, func(options *server.Options) {
		if started == hub {
			hubOptions = options
		}
		if started >= threeNodes {
			hubAddress := net.JoinHostPort(hubOptions.Host, strconv.Itoa(hubOptions.Port))
			if err := placeOnEveryNode(t, hubAddress, started); err != nil {
				t.Fatalf("a stream on all %d nodes before %s starts: %v", started, options.ServerName, err)
			}
		}
		started++
	})

	difftest.Assert(t, "started nodes", sixNodes, started)
}

func placeOnEveryNode(t *testing.T, address string, nodes int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
	defer cancel()
	js := natsjstest.JetStream(t, address)
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     placedStream,
		Replicas: nodes,
	}); err != nil {
		return fmt.Errorf("create: %w", err)
	}
	if err := js.DeleteStream(ctx, placedStream); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	return nil
}
