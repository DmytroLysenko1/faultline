package graph

import (
	"testing"
	"unsafe"
)

type modelledLimits struct {
	name   string
	limits Limits
}

func modelledCases() []modelledLimits {
	return []modelledLimits{
		{
			name: "small",
			limits: Limits{
				MaxNodes: 1_000,
				MaxEdges: 5_000,
			},
		},
		{
			name: "almost no edges",
			limits: Limits{
				MaxNodes: 20_001,
				MaxEdges: 1,
			},
		},
		{
			name: "default",
			limits: Limits{
				MaxNodes: 10_000,
				MaxEdges: 50_000,
			},
		},
	}
}

func allocatedBytes[T any](count int) int64 {
	var element T
	backing := append([]T(nil), make([]T, count)...)
	return int64(cap(backing)) * int64(unsafe.Sizeof(element))
}

func TestTheViewModelCoversTheBackingArraysOfItsTwoSlices(t *testing.T) {
	for _, tt := range modelledCases() {
		t.Run(tt.name, func(t *testing.T) {
			allocated := allocatedBytes[Node](tt.limits.MaxNodes) + allocatedBytes[Edge](tt.limits.MaxEdges)
			if model := tt.limits.ViewHeapBytes(); allocated > model {
				t.Errorf("the two slices of a view take %d bytes, model %d", allocated, model)
			}
		})
	}
}

func TestTheIndexModelCoversTheBackingArraysOfItsTwoSlices(t *testing.T) {
	for _, tt := range modelledCases() {
		t.Run(tt.name, func(t *testing.T) {
			allocated := allocatedBytes[*Node](tt.limits.MaxNodes) + allocatedBytes[*Edge](tt.limits.MaxEdges)
			if model := tt.limits.CheckpointIndexBytes(); allocated > model {
				t.Errorf("the two slices of the checkpoint index take %d bytes, model %d", allocated, model)
			}
		})
	}
}

func TestTheWorstHeapCoversTheKeptOrderBesideTheNodesAndEdges(t *testing.T) {
	for _, tt := range modelledCases() {
		t.Run(tt.name, func(t *testing.T) {
			kept := allocatedBytes[*Node](tt.limits.MaxNodes) + allocatedBytes[*Edge](tt.limits.MaxEdges)
			if room := tt.limits.WorstCaseHeapBytes() - tt.limits.nodesAndEdgesHeapBytes(); kept > room {
				t.Errorf("the kept order takes %d bytes, the model leaves %d", kept, room)
			}
		})
	}
}
