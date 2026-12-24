package graph_test

import (
	"testing"
	"unsafe"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
)

func TestTheMarksTakeNoHeap(t *testing.T) {
	type sizes struct {
		Node, Edge, Evidence uintptr
	}
	want := sizes{
		Node:     80,
		Edge:     64,
		Evidence: 32,
	}
	got := sizes{
		Node:     unsafe.Sizeof(graph.Node{}),
		Edge:     unsafe.Sizeof(graph.Edge{}),
		Evidence: unsafe.Sizeof(graph.Evidence{}),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("sizes in bytes (-want +got):\n%s", diff)
	}
}
