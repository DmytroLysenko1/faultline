package natsjstest_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	threeNodes = 3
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
