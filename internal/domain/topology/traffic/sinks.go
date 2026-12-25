package traffic

import (
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type subjectSink struct {
	traffic *Traffic
}

func (s subjectSink) Emit(key subjectKey, pane stream.Pane, cell *red.Cell) {
	s.traffic.emitSubject(key, pane, cell)
}

func (s subjectSink) Retire(key subjectKey, _ stream.Window, cell *red.Cell) {
	s.traffic.give(&Row{
		Kind:    SeriesSubject,
		Subject: key.Kind,
		Handle:  key.Subject,
		Counts:  cell.Counts,
		latency: &cell.Latency,
	})
	cell.Release(s.traffic.arena)
}

func (subjectSink) Closed(subjectKey) {}

type operationSink struct {
	traffic *Traffic
}

func (s operationSink) Emit(operationKey, stream.Pane, *red.Counts) {
	s.traffic.counters.Finals++
}

func (s operationSink) Retire(key operationKey, _ stream.Window, counts *red.Counts) {
	s.traffic.give(&Row{
		Kind:      SeriesOperation,
		Subject:   key.Kind,
		Handle:    key.Subject,
		Operation: int32(key.Operation),
		Counts:    *counts,
	})
}

func (s operationSink) Closed(key operationKey) {
	s.traffic.registry.Release(s.traffic.book.owner(key), key.Operation)
}

type overflowSink struct {
	traffic *Traffic
}

func (s overflowSink) Emit(subjectKey, stream.Pane, *red.Counts) {
	s.traffic.counters.Finals++
}

func (s overflowSink) Retire(key subjectKey, _ stream.Window, counts *red.Counts) {
	s.traffic.give(&Row{
		Kind:    SeriesOverflow,
		Subject: key.Kind,
		Handle:  key.Subject,
		Counts:  *counts,
	})
}

func (overflowSink) Closed(subjectKey) {}
