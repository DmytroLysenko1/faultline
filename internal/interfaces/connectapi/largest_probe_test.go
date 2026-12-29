//go:build !race

package connectapi_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

func TestLargestAllowedGraphFitsTheSendLimit(t *testing.T) {
	checkWorstGraph(t, traffic.MaxServedNodes, traffic.MaxServedEdges)
}
