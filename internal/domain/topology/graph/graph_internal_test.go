package graph

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
)

func TestGrowthDropsTheKeptOrderBeforeTheNextViewBuildsAnother(t *testing.T) {
	type kept struct {
		Nodes int
		Edges int
	}
	services, err := New(Limits{
		MaxNodes: 10,
		MaxEdges: 10,
	}, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cart := resource.ServiceRef{
		Name: "cart",
	}
	shop := resource.ServiceRef{
		Name: "shop",
	}
	bank := resource.ServiceRef{
		Name: "bank",
	}
	steps := []struct {
		name   string
		change Change
		want   kept
	}{
		{
			name: "a new node",
			change: Change{
				Services: []resource.ServiceRef{cart, shop},
			},
		},
		{
			name: "a new edge",
			change: Change{
				Calls: []call.Call{
					{
						Caller: cart,
						Callee: shop,
					},
				},
			},
			want: kept{
				Nodes: 2,
			},
		},
		{
			name: "a known edge",
			change: Change{
				Calls: []call.Call{
					{
						Caller: cart,
						Callee: shop,
					},
				},
			},
			want: kept{
				Nodes: 2,
				Edges: 1,
			},
		},
		{
			name: "one more node",
			change: Change{
				Services: []resource.ServiceRef{bank},
			},
			want: kept{
				Edges: 1,
			},
		},
		{
			name: "one more edge",
			change: Change{
				Calls: []call.Call{
					{
						Caller: shop,
						Callee: bank,
					},
				},
			},
			want: kept{
				Nodes: 3,
			},
		},
	}
	for _, step := range steps {
		services.Apply(&step.change)
		got := kept{
			Nodes: cap(services.nodeOrder),
			Edges: cap(services.edgeOrder),
		}
		if diff := cmp.Diff(step.want, got); diff != "" {
			t.Errorf("pointers kept after %s (-want +got):\n%s", step.name, diff)
		}
		services.CurrentView()
	}
}
