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
	traffic   *Traffic
	latency   *sketch.Sketch
}

func (r *Row) Names() (caller, callee resource.ServiceRef) {
	return r.traffic.book.services(subjectKey{
		Subject: r.Handle,
		Kind:    r.Subject,
	})
}

func (r *Row) OperationName() operation.Operation {
	if r.Kind != SeriesOperation {
		return operation.Operation{}
	}
	return r.traffic.registry.Operation(cardinality.ID(r.Operation))
}

func (r *Row) AppendLatency(to []byte) []byte {
	if r.latency == nil {
		return to
	}
	return r.traffic.arena.AppendBins(to, r.latency)
}
