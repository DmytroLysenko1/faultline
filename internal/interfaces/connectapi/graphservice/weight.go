package graphservice

import (
	"fmt"
	"unsafe"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const FieldResponseBudget fielderr.Name = "graphservice.ResponseBudget"

const (
	nodeResponseBytes      = 3_392
	edgeResponseBytes      = 816
	responseEnvelopeBytes  = size.KiB
	nodeTreeBytes          = 1_072
	edgeTreeBytes          = 960
	marshalPeakNumerator   = 5
	marshalPeakDenominator = 2
	nodeViewBytes          = int64(unsafe.Sizeof(topology.NodeView{}))
	edgeViewBytes          = int64(unsafe.Sizeof(topology.EdgeView{}))
)

func ResponseBytes(nodes, edges int) int64 {
	return int64(nodes)*nodeResponseBytes + int64(edges)*edgeResponseBytes + responseEnvelopeBytes
}

func ResponseTreeBytes(nodes, edges int) int64 {
	return int64(nodes)*nodeTreeBytes + int64(edges)*edgeTreeBytes
}

func WrittenWeight(nodes, edges int) int64 {
	return ResponseTreeBytes(nodes, edges) + ResponseBytes(nodes, edges)
}

func ResponseWeight(nodes, edges int) int64 {
	view := int64(nodes)*nodeViewBytes + int64(edges)*edgeViewBytes
	return view + ResponseTreeBytes(nodes, edges) +
		ResponseBytes(nodes, edges)*marshalPeakNumerator/marshalPeakDenominator
}

const (
	MinResponseBudget = size.MiB
	MaxResponseBudget = size.GiB
)

func ValidateResponseBudget(budget int64, maxNodes, maxEdges int) error {
	if err := fielderr.Sizes(FieldResponseBudget).Between(MinResponseBudget, MaxResponseBudget).Check(budget); err != nil {
		return err
	}
	return checkWorstResponse(budget, maxNodes, maxEdges)
}

func LeastResponseBudget(maxNodes, maxEdges int) int64 {
	return max(MinResponseBudget, ResponseWeight(maxNodes, maxEdges))
}

func checkWorstResponse(budget int64, maxNodes, maxEdges int) error {
	least := LeastResponseBudget(maxNodes, maxEdges)
	if budget >= least {
		return nil
	}
	return &fielderr.Error{
		Field:  FieldResponseBudget,
		Err:    fmt.Errorf("%d %w the worst response at the graph limits (%d)", budget, fielderr.ErrBelow, least),
		Inputs: []fielderr.Name{traffic.FieldMaxNodes, traffic.FieldMaxEdges},
	}
}
