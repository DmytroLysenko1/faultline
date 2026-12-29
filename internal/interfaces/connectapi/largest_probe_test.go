//go:build !race

package connectapi_test

import "testing"

const (
	maxConfiguredNodes = 20_000
	maxConfiguredEdges = 100_000
)

func TestLargestAllowedGraphFitsTheSendLimit(t *testing.T) {
	checkWorstGraph(t, maxConfiguredNodes, maxConfiguredEdges)
}
