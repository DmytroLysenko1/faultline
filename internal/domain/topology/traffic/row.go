package traffic

import (
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

type Row struct {
	Kind      SeriesKind
	Subject   SubjectKind
	Handle    int32
	Operation int32
	Counts    red.Counts
	latency   *sketch.Sketch
	traffic   *Traffic
	turn      uint64
}

func (r Row) owner() *Traffic {
	if r.turn != r.traffic.turn {
		panic("traffic: a row is read after its call")
	}
	return r.traffic
}

func (r Row) Names() (caller, callee resource.ServiceRef) {
	return r.owner().book.services(subjectKey{
		Subject: r.Handle,
		Kind:    r.Subject,
	})
}

func (r Row) OperationName() operation.Operation {
	owner := r.owner()
	if r.Kind != SeriesOperation {
		return operation.Operation{}
	}
	return owner.registry.Operation(cardinality.ID(r.Operation))
}

func (r Row) AppendLatency(to []byte) []byte {
	owner := r.owner()
	if r.latency == nil {
		return to
	}
	return owner.arena.AppendBins(to, r.latency)
}
