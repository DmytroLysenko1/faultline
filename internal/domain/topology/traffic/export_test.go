package traffic

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type engine interface {
	Begin(mark stream.Mark, anchor time.Time)
	End()
}

func (t *Traffic) MoveOneEngine(name string, by time.Duration) {
	engines := map[string]engine{
		"subjects":   t.subjects,
		"operations": t.operations,
		"overflow":   t.overflow,
	}
	ahead := stream.Mark{
		Time:  t.watermark.Current.Time.Add(by),
		Known: true,
	}
	engines[name].Begin(ahead, ahead.Time)
	engines[name].End()
}

func (t *Traffic) ForgetNode(node int) {
	t.book.nodes[node] = resource.ServiceRef{}
}

func (t *Traffic) ForgetEdge(edge int) {
	t.book.edges[edge] = edgeEnds{}
}
