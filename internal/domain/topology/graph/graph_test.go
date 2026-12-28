package graph_test

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
)

type applyArgs struct {
	Limits   graph.Limits
	Services []resource.ServiceRef
	Calls    []call.Call
	Lost     []call.Lost
}

type applyResult struct {
	View  graph.View
	Stats graph.Stats
}

func node(name string) graph.Node {
	return graph.Node{
		ID:      graph.ServiceNodeID(telemetrytest.Service(name)),
		Service: telemetrytest.Service(name),
	}
}

func newTestGraph(t *testing.T, limits graph.Limits) *graph.Graph {
	t.Helper()
	services, err := graph.New(limits, telemetrytest.Epoch())
	if err != nil {
		t.Fatalf("graph.New: %v", err)
	}
	return services
}

func TestNewRejectsInvalidLimits(t *testing.T) {
	tests := []struct {
		Name    string
		Args    graph.Limits
		Want    string
		WantErr error
	}{
		{
			Name: "zero max nodes",
			Args: graph.Limits{
				MaxEdges: 1,
			},
			Want:    "invalid graph limits: max nodes 0 must be in 1 … 2147483647",
			WantErr: graph.ErrInvalidLimits,
		},
		{
			Name: "zero max edges",
			Args: graph.Limits{
				MaxNodes: 1,
			},
			Want:    "invalid graph limits: max edges 0 must be in 1 … 2147483647",
			WantErr: graph.ErrInvalidLimits,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			_, err := graph.New(tt.Args, telemetrytest.Epoch())
			if !errors.Is(err, tt.WantErr) {
				t.Fatalf("err = %v, want %v", err, tt.WantErr)
			}
			if diff := cmp.Diff(tt.Want, err.Error()); diff != "" {
				t.Errorf("message mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestGraphApply(t *testing.T) {
	frontendToCart := call.Call{
		Caller: telemetrytest.Service("frontend"),
		Callee: telemetrytest.Service("cart"),
		Failed: true,
	}
	changedAt := telemetrytest.Epoch().Add(time.Second)
	tests := []struct {
		Name    string
		Args    applyArgs
		Want    applyResult
		WantErr error
	}{
		{
			Name: "spans add nodes, calls add an edge, unanswered calls land on the caller",
			Args: applyArgs{
				Limits: graph.Limits{
					MaxNodes: 10,
					MaxEdges: 10,
				},
				Services: []resource.ServiceRef{
					telemetrytest.Service("frontend"),
					telemetrytest.Service("cart"),
				},
				Calls: []call.Call{
					frontendToCart,
				},
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("frontend"),
						Side:    role.Caller,
						Failed:  true,
					},
				},
			},
			Want: applyResult{
				View: graph.View{
					Revision:    1,
					GeneratedAt: changedAt,
					Nodes: []graph.Node{
						node("cart"),
						{
							ID:                    node("frontend").ID,
							Service:               telemetrytest.Service("frontend"),
							UnansweredCalls:       1,
							UnansweredFailedCalls: 1,
						},
					},
					Edges: []graph.Edge{
						{
							Source:      node("frontend").ID,
							Target:      node("cart").ID,
							Callee:      1,
							Calls:       1,
							FailedCalls: 1,
						},
					},
				},
			},
		},
		{
			Name: "a repeated service adds one node",
			Args: applyArgs{
				Limits: graph.Limits{
					MaxNodes: 10,
					MaxEdges: 10,
				},
				Services: []resource.ServiceRef{
					telemetrytest.Service("cart"),
					telemetrytest.Service("cart"),
				},
			},
			Want: applyResult{
				View: graph.View{
					Revision:    1,
					GeneratedAt: changedAt,
					Nodes: []graph.Node{
						node("cart"),
					},
				},
			},
		},
		{
			Name: "a new edge beyond the edge limit is counted as overflow",
			Args: applyArgs{
				Limits: graph.Limits{
					MaxNodes: 10,
					MaxEdges: 1,
				},
				Services: []resource.ServiceRef{
					telemetrytest.Service("frontend"),
					telemetrytest.Service("cart"),
				},
				Calls: []call.Call{
					frontendToCart,
					{
						Caller: telemetrytest.Service("cart"),
						Callee: telemetrytest.Service("frontend"),
					},
				},
			},
			Want: applyResult{
				View: graph.View{
					Revision:    1,
					GeneratedAt: changedAt,
					Nodes: []graph.Node{
						node("cart"),
						node("frontend"),
					},
					Edges: []graph.Edge{
						{
							Source:      node("frontend").ID,
							Target:      node("cart").ID,
							Callee:      1,
							Calls:       1,
							FailedCalls: 1,
						},
					},
				},
				Stats: graph.Stats{
					GraphOverflow: 1,
				},
			},
		},
		{
			Name: "everything beyond the limits is counted as overflow",
			Args: applyArgs{
				Limits: graph.Limits{
					MaxNodes: 1,
					MaxEdges: 1,
				},
				Services: []resource.ServiceRef{
					telemetrytest.Service("frontend"),
					telemetrytest.Service("cart"),
				},
				Calls: []call.Call{
					frontendToCart,
				},
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("cart"),
						Side:    role.Caller,
					},
				},
			},
			Want: applyResult{
				View: graph.View{
					Revision:    1,
					GeneratedAt: changedAt,
					Nodes: []graph.Node{
						node("frontend"),
					},
				},
				Stats: graph.Stats{
					GraphOverflow:      1,
					UnansweredOverflow: 1,
					NodeOverflow:       1,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			services := newTestGraph(t, tt.Args.Limits)
			services.Begin(changedAt, false)
			services.Apply(&graph.Change{
				Services: tt.Args.Services,
				Calls:    tt.Args.Calls,
			})
			for _, half := range tt.Args.Lost {
				services.Lose(half)
			}
			got := applyResult{
				View:  services.CurrentView(),
				Stats: services.Stats,
			}
			if diff := cmp.Diff(tt.Want, got, cmpopts.EquateEmpty(), shapeOnly()); diff != "" {
				t.Errorf("graph mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCurrentViewRebuildsOnlyAfterChange(t *testing.T) {
	services := newTestGraph(t, graph.Limits{
		MaxNodes: 10,
		MaxEdges: 10,
	})
	frontend := []resource.ServiceRef{
		telemetrytest.Service("frontend"),
	}
	services.Begin(telemetrytest.Epoch().Add(time.Second), false)
	services.Apply(&graph.Change{
		Services: frontend,
	})
	first := services.CurrentView()
	services.Begin(telemetrytest.Epoch().Add(2*time.Second), false)
	services.Apply(&graph.Change{
		Services: frontend,
	})
	if diff := cmp.Diff(first, services.CurrentView()); diff != "" {
		t.Errorf("view changed without new graph data (-first +second):\n%s", diff)
	}
}

func TestGeneratedAtFollowsTheClockBackAfterAJump(t *testing.T) {
	services := newTestGraph(t, graph.Limits{
		MaxNodes: 10,
		MaxEdges: 10,
	})
	jumped := telemetrytest.Epoch().Add(26 * time.Hour)
	services.Begin(jumped, false)
	services.Apply(&graph.Change{
		Services: []resource.ServiceRef{
			telemetrytest.Service("frontend"),
		},
	})
	ahead := services.CurrentView()
	for seconds := range 36 {
		services.Begin(telemetrytest.Epoch().Add(time.Duration(seconds)*time.Second), false)
	}
	services.Apply(&graph.Change{
		Services: []resource.ServiceRef{
			telemetrytest.Service("cart"),
		},
	})
	back := services.CurrentView()
	if !ahead.GeneratedAt.Equal(jumped) || !back.GeneratedAt.Equal(telemetrytest.Epoch().Add(35*time.Second)) {
		t.Errorf("generated at %v then %v, want %v then %v", ahead.GeneratedAt, back.GeneratedAt, jumped, telemetrytest.Epoch().Add(35*time.Second))
	}
	if ahead.Revision != 1 || back.Revision != 2 {
		t.Errorf("revision %d then %d, want 1 then 2", ahead.Revision, back.Revision)
	}
}

func TestOneBatchBehindDoesNotMoveGeneratedAtBack(t *testing.T) {
	services := newTestGraph(t, graph.Limits{
		MaxNodes: 10,
		MaxEdges: 10,
	})
	services.Begin(telemetrytest.Epoch().Add(2*time.Second), false)
	services.Apply(&graph.Change{
		Services: []resource.ServiceRef{
			telemetrytest.Service("frontend"),
		},
	})
	services.CurrentView()
	services.Begin(telemetrytest.Epoch().Add(time.Second), false)
	services.Apply(&graph.Change{
		Services: []resource.ServiceRef{
			telemetrytest.Service("cart"),
		},
	})
	got := services.CurrentView()
	want := graph.View{
		Revision:    2,
		GeneratedAt: telemetrytest.Epoch().Add(2 * time.Second),
		Nodes: []graph.Node{
			node("cart"),
			node("frontend"),
		},
	}
	if diff := cmp.Diff(want, got, cmpopts.EquateEmpty(), shapeOnly()); diff != "" {
		t.Errorf("view mismatch (-want +got):\n%s", diff)
	}
}

type viewRows struct {
	Nodes []graph.Node
	Edges []graph.Edge
}

func rowsOf(view *graph.View) viewRows {
	return viewRows{
		Nodes: view.Nodes,
		Edges: view.Edges,
	}
}

func rowsSortedAnew(services *graph.Graph) viewRows {
	rows := viewRows{
		Nodes: make([]graph.Node, 0, len(services.Nodes)),
		Edges: make([]graph.Edge, 0, len(services.Edges)),
	}
	for _, known := range services.Nodes {
		rows.Nodes = append(rows.Nodes, *known)
	}
	for _, known := range services.Edges {
		rows.Edges = append(rows.Edges, *known)
	}
	slices.SortFunc(rows.Nodes, func(a, b graph.Node) int {
		return graph.CompareNodes(&a, &b)
	})
	slices.SortFunc(rows.Edges, func(a, b graph.Edge) int {
		return graph.CompareEdges(&a, &b)
	})
	return rows
}

func restoredCopy(t *testing.T, services *graph.Graph) *graph.Graph {
	t.Helper()
	restored, err := restoreGraph(services.Limits, graphCheckpoint(t, services))
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	return restored
}

func TestEveryViewHoldsTheWholeGraphSortedAnew(t *testing.T) {
	const scenarios, steps = 40, 40
	rng := rand.New(rand.NewPCG(20261226, 1))
	for scenario := range scenarios {
		services := newTestGraph(t, restoreLimits)
		for step := range steps {
			services.Begin(telemetrytest.Epoch().Add(time.Duration(step)*time.Second), false)
			services.Apply(new(randomChange(rng)))
			if rng.IntN(3) == 0 {
				continue
			}
			view := services.CurrentView()
			if diff := cmp.Diff(rowsSortedAnew(services), rowsOf(&view), cmpopts.EquateEmpty()); diff != "" {
				t.Fatalf("scenario %d, step %d (-graph +view):\n%s", scenario, step, diff)
			}
			if rng.IntN(4) != 0 {
				continue
			}
			services = restoredCopy(t, services)
			view = services.CurrentView()
			if diff := cmp.Diff(rowsSortedAnew(services), rowsOf(&view), cmpopts.EquateEmpty()); diff != "" {
				t.Fatalf("scenario %d, step %d after a restore (-graph +view):\n%s", scenario, step, diff)
			}
		}
	}
}

func namedChange(names ...string) *graph.Change {
	change := &graph.Change{}
	for _, name := range names {
		change.Services = append(change.Services, telemetrytest.Service(name))
		change.Served = append(change.Served, telemetrytest.Service(name))
		change.Calls = append(change.Calls, call.Call{
			Caller: telemetrytest.Service(name),
			Callee: telemetrytest.Service(names[0]),
		})
	}
	return change
}

func TestAViewHandedOutStaysAsItWas(t *testing.T) {
	services := newTestGraph(t, graph.Limits{
		MaxNodes: 10,
		MaxEdges: 10,
	})
	services.Apply(namedChange("cart", "shop"))
	held := services.CurrentView()
	before := viewRows{
		Nodes: slices.Clone(held.Nodes),
		Edges: slices.Clone(held.Edges),
	}

	services.Apply(namedChange("cart", "shop"))
	services.CurrentView()
	services.Apply(namedChange("cart", "auth"))
	services.CurrentView()

	if diff := cmp.Diff(before, rowsOf(&held)); diff != "" {
		t.Errorf("a held view moved (-before +after):\n%s", diff)
	}
}

func TestAViewWithoutNewNodesOrEdgesTakesOnlyItsOwnTwoSlices(t *testing.T) {
	services := fullGraph(t, graph.Limits{
		MaxNodes: 100,
		MaxEdges: 500,
	})
	served := &graph.Change{
		Served: []resource.ServiceRef{
			telemetrytest.WorstService(0),
		},
	}
	services.Apply(served)

	allocations := testing.AllocsPerRun(100, func() {
		services.Apply(served)
		services.CurrentView()
	})

	if allocations != 2 {
		t.Errorf("a view after counters moved took %v allocations, want 2", allocations)
	}
}

func shapeOnly() cmp.Option {
	return cmp.Options{
		cmpopts.IgnoreFields(graph.Node{}, "Handle", "Served"),
		cmpopts.IgnoreFields(graph.Edge{}, "Handle"),
	}
}

func fullGraph(t *testing.T, limits graph.Limits) *graph.Graph {
	t.Helper()
	services := make([]resource.ServiceRef, 0, limits.MaxNodes)
	for index := range limits.MaxNodes {
		services = append(services, telemetrytest.WorstService(index))
	}
	calls := make([]call.Call, 0, limits.MaxEdges)
	for index := range limits.MaxEdges {
		calls = append(calls, call.Call{
			Caller: services[index%limits.MaxNodes],
			Callee: services[(index/limits.MaxNodes+index+1)%limits.MaxNodes],
		})
	}
	built, err := graph.New(limits, telemetrytest.Epoch())
	if err != nil {
		t.Fatalf("graph.New: %v", err)
	}
	built.Begin(telemetrytest.Epoch(), false)
	built.Apply(&graph.Change{
		Services: services,
		Calls:    calls,
	})
	built.CurrentView()
	return built
}

func TestAGraphRefusedServicesOnlyWhereItHadNoRoom(t *testing.T) {
	tests := []struct {
		Name  string
		Args  []resource.ServiceRef
		Limit int
		Want  bool
	}{
		{
			Name:  "at its limit, nobody refused",
			Args:  services("frontend", "cart"),
			Limit: 2,
		},
		{
			Name:  "a third service refused at two",
			Args:  services("frontend", "cart", "payment"),
			Limit: 2,
			Want:  true,
		},
		{
			Name:  "a third service refused at two, asked for three",
			Args:  services("frontend", "cart", "payment"),
			Limit: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			built := newTestGraph(t, graph.Limits{
				MaxNodes: 2,
				MaxEdges: 1,
			})
			built.Begin(telemetrytest.Epoch(), false)
			built.Apply(&graph.Change{
				Services: tt.Args,
			})

			if got := built.RefusedNodesAt(tt.Limit); got != tt.Want {
				t.Errorf("RefusedNodesAt(%d) = %t, want %t", tt.Limit, got, tt.Want)
			}
		})
	}
}
