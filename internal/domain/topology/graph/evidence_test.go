package graph_test

import (
	"testing"
	"time"
	"unsafe"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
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

type heardGraph struct {
	*graph.Graph
	now time.Time
}

func (g *heardGraph) after(gap time.Duration) {
	g.now = g.now.Add(gap)
	g.Begin(g.now, false)
}

func (g *heardGraph) hearEvery30s(length time.Duration, names ...string) {
	for range length / (30 * time.Second) {
		g.after(30 * time.Second)
		for _, service := range services(names...) {
			g.Hear(service)
		}
	}
}

func TestStatusOfReadsTheFailureOfTheCallerNotOfTheCallee(t *testing.T) {
	statuses := map[string]graph.Status{
		"frontend": graph.Unconfirmed,
		"cart":     graph.Inactive,
	}
	for failed, want := range statuses {
		t.Run(failed+" failed", func(t *testing.T) {
			g := heardGraph{
				Graph: newTestGraph(t, graph.Limits{
					MaxNodes: 2,
					MaxEdges: 1,
				}),
				now: telemetrytest.Epoch(),
			}
			g.after(time.Second)
			applied := g.Apply(&graph.Change{
				Services: services("frontend", "cart"),
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
			})
			edge := g.EdgesByHandle()[applied.CallEdges[0]]
			g.hearEvery30s(10*time.Minute, "frontend", "cart")
			g.Lose(call.Lost{
				Service: telemetrytest.Service(failed),
				Side:    role.Caller,
				Failed:  true,
			})
			if got := g.StatusOf(edge, g.Observed.Moment()); got != want {
				t.Errorf("status = %v, want %v", got, want)
			}
		})
	}
}

func TestWhatTheGraphWritesAboutAService(t *testing.T) {
	const started = 60
	lose := func(half call.Lost) func(g *heardGraph) {
		half.Service = telemetrytest.Service("shop")
		return func(g *heardGraph) {
			g.Lose(half)
		}
	}
	type written struct {
		Evidence    graph.Evidence
		SilentSince time.Duration
	}
	const never = -1
	enrolled := graph.Evidence{
		HeardAt:        started,
		LastDataAtUnix: telemetrytest.Epoch().Unix() + started,
	}
	lost := func(mark func(evidence *graph.Evidence)) graph.Evidence {
		evidence := enrolled
		mark(&evidence)
		return evidence
	}
	tests := []struct {
		name string
		do   func(g *heardGraph)
		want written
	}{
		{
			name: "heard without a gap",
			do: func(g *heardGraph) {
				g.hearEvery30s(5*time.Minute, "shop")
			},
			want: written{
				Evidence: graph.Evidence{
					HeardAt:        started + 300,
					LastDataAtUnix: telemetrytest.Epoch().Unix() + started + 300,
				},
				SilentSince: never,
			},
		},
		{
			name: "heard again after 60 s",
			do: func(g *heardGraph) {
				g.hearEvery30s(30*time.Second, "cart")
				g.hearEvery30s(30*time.Second, "shop")
			},
			want: written{
				Evidence: graph.Evidence{
					HeardAt:         started + 60,
					CallUnknownAt:   started + 60,
					CallerUnknownAt: started + 60,
					LastDataAtUnix:  telemetrytest.Epoch().Unix() + started + 60,
				},
				SilentSince: never,
			},
		},
		{
			name: "silent for 300 s",
			do: func(g *heardGraph) {
				g.hearEvery30s(5*time.Minute, "cart")
			},
			want: written{
				Evidence:    enrolled,
				SilentSince: never,
			},
		},
		{
			name: "silent for 330 s",
			do: func(g *heardGraph) {
				g.hearEvery30s(5*time.Minute+30*time.Second, "cart")
			},
			want: written{
				Evidence:    enrolled,
				SilentSince: started * time.Second,
			},
		},
		{
			name: "a call without an answer",
			do: lose(call.Lost{
				Side: role.Caller,
			}),
			want: written{
				Evidence: lost(func(evidence *graph.Evidence) {
					evidence.CallUnknownAt = started
				}),
				SilentSince: never,
			},
		},
		{
			name: "a failed call without an answer",
			do: lose(call.Lost{
				Side:   role.Caller,
				Failed: true,
			}),
			want: written{
				Evidence: lost(func(evidence *graph.Evidence) {
					evidence.FailedAt = started
				}),
				SilentSince: never,
			},
		},
		{
			name: "a request without a caller, answered with an error",
			do: lose(call.Lost{
				Side:   role.Callee,
				Failed: true,
			}),
			want: written{
				Evidence: lost(func(evidence *graph.Evidence) {
					evidence.CallerUnknownAt = started
				}),
				SilentSince: never,
			},
		},
		{
			name: "an evicted caller",
			do: lose(call.Lost{
				Side:    role.Caller,
				Evicted: true,
			}),
			want: written{
				Evidence: lost(func(evidence *graph.Evidence) {
					evidence.CallUnknownAt, evidence.EvictedAt = started, started
				}),
				SilentSince: never,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := &heardGraph{
				Graph: newTestGraph(t, graph.Limits{
					MaxNodes: 2,
					MaxEdges: 1,
				}),
				now: telemetrytest.Epoch(),
			}
			g.after(0)
			for range started / 30 {
				g.after(30 * time.Second)
				g.Apply(&graph.Change{
					Services: services("shop", "cart"),
				})
			}

			tt.do(g)

			node := g.Nodes[telemetrytest.Service("shop")]
			got := written{
				Evidence:    g.Evidence[node.Handle],
				SilentSince: never,
			}
			if since := g.SilentSince(node, g.Observed.Moment()); !since.IsZero() {
				got.SilentSince = since.Sub(telemetrytest.Epoch())
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("evidence (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnansweredCallOfAnUnknownServiceIsCountedAsOverflow(t *testing.T) {
	for name, tt := range map[string]struct {
		half call.Lost
		want uint64
	}{
		"expired caller": {
			half: call.Lost{
				Side: role.Caller,
			},
			want: 1,
		},
		"evicted caller": {
			half: call.Lost{
				Side:    role.Caller,
				Evicted: true,
			},
		},
		"expired callee": {
			half: call.Lost{
				Side: role.Callee,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTestGraph(t, graph.Limits{
				MaxNodes: 1,
				MaxEdges: 1,
			})
			tt.half.Service = telemetrytest.Service("stranger")

			g.Lose(tt.half)

			if got := g.Stats.UnansweredOverflow; got != tt.want {
				t.Errorf("%d unanswered calls over the limit, want %d", got, tt.want)
			}
		})
	}
}
