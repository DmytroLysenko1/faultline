package topologytest

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

type Series struct {
	Kind      traffic.SeriesKind
	Subject   traffic.SubjectKind
	Caller    resource.ServiceRef
	Callee    resource.ServiceRef
	Operation operation.Operation
}

type LoggedRow struct {
	From    time.Time
	Series  Series
	Counts  red.Counts
	Latency []byte
}

type LoggedWindow struct {
	From      time.Time
	To        time.Time
	NodesFull bool
	Silent    traffic.Pause
	Rows      []LoggedRow
}

type LoggedLateness struct {
	Service  resource.ServiceRef
	Lateness traffic.Lateness
}

func KnownSince(at time.Time) traffic.Continuity {
	return traffic.Continuity{
		Since: at,
		Heard: at,
	}
}

func FullyReadFrom(limits *topology.Limits, receivedAt time.Time) time.Time {
	kept := traffic.Limits{
		Windows:    limits.Windows,
		PairingTTL: limits.PairingTTL,
	}
	return kept.CompleteFrom(receivedAt)
}

func Export(receivedAt time.Time) *batch.Batch {
	return &batch.Batch{
		Times: batch.AtOnce(receivedAt),
	}
}

type WindowLog struct {
	Windows []LoggedWindow
	Late    []LoggedLateness
	open    bool
}

func (l *WindowLog) Open(from, to time.Time, nodesFull bool, silent traffic.Pause) {
	l.mustBe(!l.open, "a window opened before the previous one closed")
	l.open = true
	l.Windows = append(l.Windows, LoggedWindow{
		From:      from,
		To:        to,
		NodesFull: nodesFull,
		Silent:    silent,
	})
}

func (l *WindowLog) Row(row traffic.Row) {
	l.mustBe(l.open, "a row outside a window")
	last := &l.Windows[len(l.Windows)-1]
	last.Rows = append(last.Rows, LoggedRow{
		From:    last.From,
		Series:  seriesOf(row),
		Counts:  row.Counts,
		Latency: row.AppendLatency(nil),
	})
}

func (l *WindowLog) Close() {
	l.mustBe(l.open, "a window closed twice")
	l.open = false
}

func (l *WindowLog) Incomplete(service resource.ServiceRef, late traffic.Lateness) {
	l.Late = append(l.Late, LoggedLateness{
		Service:  service,
		Lateness: late,
	})
}

func (l *WindowLog) mustBe(kept bool, broken string) {
	if !kept {
		panic("window log: " + broken)
	}
}

func (l *WindowLog) Rows() []LoggedRow {
	var rows []LoggedRow
	for i := range l.Windows {
		rows = append(rows, l.Windows[i].Rows...)
	}
	return rows
}

func (w *LoggedWindow) ServedBy(service string) uint64 {
	requests := uint64(0)
	for i := range w.Rows {
		series := &w.Rows[i].Series
		if series.Kind == traffic.SeriesSubject && series.Subject == traffic.SubjectNode && series.Callee.Name == service {
			requests += w.Rows[i].Counts.Requests
		}
	}
	return requests
}

func LatencyBins(tb testing.TB, latencies ...time.Duration) []byte {
	tb.Helper()
	arena, err := sketch.NewArena(sketch.MaxEntriesPerSketch)
	if err != nil {
		tb.Fatalf("sketch.NewArena: %v", err)
	}
	var recorded sketch.Sketch
	for _, latency := range latencies {
		arena.Add(&recorded, int64(latency))
	}
	return arena.AppendBins(nil, &recorded)
}

func seriesOf(row traffic.Row) Series {
	caller, callee := row.Names()
	return Series{
		Kind:      row.Kind,
		Subject:   row.Subject,
		Caller:    caller,
		Callee:    callee,
		Operation: row.OperationName(),
	}
}
