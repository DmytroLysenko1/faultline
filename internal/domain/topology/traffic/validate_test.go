package traffic_test

import (
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

var trafficEnv = fielderrtest.Names{
	traffic.FieldWindowSize:        "WINDOW_SIZE",
	traffic.FieldEarlyFirePeriod:   "EARLY_FIRE_PERIOD",
	traffic.FieldMaxNodes:          "GRAPH_MAX_NODES",
	traffic.FieldMaxEdges:          "GRAPH_MAX_EDGES",
	traffic.FieldMaxSeries:         "MAX_SERIES",
	cardinality.FieldMaxPerService: "MAX_OPERATIONS_PER_SERVICE",
}

func TestLimitsReportEveryBrokenRuleAgainstItsField(t *testing.T) {
	tests := []struct {
		name string
		args func(*traffic.Limits)
		want []string
	}{
		{
			name: "valid",
			args: func(*traffic.Limits) {},
			want: nil,
		},
		{
			name: "window that divides an hour and early fire equal to the window",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 5 * time.Minute
				l.EarlyFirePeriod = 5 * time.Minute
			},
			want: nil,
		},
		{
			name: "window that does not divide an hour renders as the config check does",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 7 * time.Second
			},
			want: []string{"WINDOW_SIZE: 7s must divide 1h0m0s without a remainder"},
		},
		{
			name: "window config the engine cannot hold renders as the config check does",
			args: func(l *traffic.Limits) {
				l.Windows.Size = time.Second
				l.Windows.Delay = 5 * time.Minute
				l.Windows.AllowedLateness = 10 * time.Minute
			},
			want: []string{
				"WINDOW_SIZE: invalid window config: delay 5m0s and lateness 10m0s need more than 256 " +
					"live windows of 1s per series",
			},
		},
		{
			name: "zero window",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 0
			},
			want: []string{"WINDOW_SIZE: invalid window config: window size 0s must be positive"},
		},
		{
			name: "early fire above the window renders as the config check does",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = 15 * time.Second
			},
			want: []string{"EARLY_FIRE_PERIOD: 15s must not be above WINDOW_SIZE (10s)"},
		},
		{
			name: "early fire is not compared with a window that already failed",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 7 * time.Second
				l.EarlyFirePeriod = 15 * time.Second
			},
			want: []string{"WINDOW_SIZE: 7s must divide 1h0m0s without a remainder"},
		},
		{
			name: "no early fire",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = 0
			},
			want: []string{"EARLY_FIRE_PERIOD: 0s must be positive"},
		},
		{
			name: "every capacity missing at once",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 0
				l.MaxEdges = -1
				l.MaxSeries = 0
			},
			want: []string{
				"GRAPH_MAX_NODES: 0 must be positive",
				"GRAPH_MAX_EDGES: -1 must be positive",
				"MAX_SERIES: 0 must be positive",
			},
		},
		{
			name: "capacities past the engine",
			args: func(l *traffic.Limits) {
				l.MaxNodes = math.MaxInt
				l.MaxSeries = stream.MaxCapacity + 1
			},
			want: []string{
				"GRAPH_MAX_NODES: 9223372036854775807 must not be above the engine capacity 16777216",
				"MAX_SERIES: 16777217 must not be above the engine capacity 16777216",
			},
		},
		{
			name: "nodes and edges that fit alone but not together",
			args: func(l *traffic.Limits) {
				l.MaxNodes = stream.MaxCapacity
				l.MaxEdges = 1
			},
			want: []string{
				"GRAPH_MAX_EDGES: 1 must not be above the engine capacity 16777216 left by GRAPH_MAX_NODES (16777216)",
			},
		},
		{
			name: "nodes and edges that fill the engine exactly",
			args: func(l *traffic.Limits) {
				l.MaxNodes = stream.MaxCapacity - 1
				l.MaxEdges = 1
			},
			want: nil,
		},
		{
			name: "zero operations per service",
			args: func(l *traffic.Limits) {
				l.MaxPerService = 0
			},
			want: []string{"MAX_OPERATIONS_PER_SERVICE: 0 must be positive and fit the operation id space of 8 owners"},
		},
		{
			name: "operations per service past the id space of every node",
			args: func(l *traffic.Limits) {
				l.MaxPerService = math.MaxInt32
			},
			want: []string{
				"MAX_OPERATIONS_PER_SERVICE: 2147483647 must be positive and fit the operation id space of 8 owners",
			},
		},
		{
			name: "operations per service are not judged against a broken node capacity",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 0
				l.MaxPerService = 0
			},
			want: []string{"GRAPH_MAX_NODES: 0 must be positive"},
		},
		{
			name: "independent rules all report",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 7 * time.Second
				l.MaxSeries = 0
			},
			want: []string{
				"WINDOW_SIZE: 7s must divide 1h0m0s without a remainder",
				"MAX_SERIES: 0 must be positive",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			tt.args(limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.Validate(), trafficEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
