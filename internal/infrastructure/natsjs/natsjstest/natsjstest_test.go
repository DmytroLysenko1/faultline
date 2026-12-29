package natsjstest_test

import (
	"net"
	"strconv"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	threeNodes = 3
	sixNodes   = 6
	hub        = 0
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

func TestANodeAfterTheThirdStartsOnlyUnderAMetadataLeader(t *testing.T) {
	var hubOptions *server.Options
	started := 0

	natsjstest.Start(t, sixNodes, func(options *server.Options) {
		if started == hub {
			hubOptions = options
		}
		if started >= threeNodes {
			hubURL := "nats://" + net.JoinHostPort(hubOptions.Host, strconv.Itoa(hubOptions.Port))
			if _, err := natsjstest.JetStream(t, hubURL).AccountInfo(t.Context()); err != nil {
				t.Errorf("JetStream before %s starts: %v, want an answer of the leader", options.ServerName, err)
			}
		}
		started++
	})

	difftest.Assert(t, "started nodes", sixNodes, started)
}
