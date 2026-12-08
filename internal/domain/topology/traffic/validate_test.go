package traffic_test

import (
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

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
			want: []string{"traffic.WindowSize: 7s must divide 1h0m0s without a remainder"},
		},
		{
			name: "window config the engine cannot hold renders as the config check does",
			args: func(l *traffic.Limits) {
				l.Windows.Size = time.Second
				l.Windows.Delay = 5 * time.Minute
				l.Windows.AllowedLateness = 10 * time.Minute
			},
			want: []string{
				"traffic.WindowSize: invalid window config: delay 5m0s and lateness 10m0s need more than 256 " +
					"live windows of 1s per series",
			},
		},
		{
			name: "a negative window",
			args: func(l *traffic.Limits) {
				l.Windows.Size = -10 * time.Second
			},
			want: []string{"traffic.WindowSize: invalid window config: window size -10s must be positive"},
		},
		{
			name: "a negative watermark delay",
			args: func(l *traffic.Limits) {
				l.Windows.Delay = -10 * time.Second
			},
			want: []string{
				"traffic.WindowSize: invalid window config: " +
					"delay -10s and allowed lateness 30s must not be negative or overflow",
			},
		},
		{
			name: "a negative allowed lateness",
			args: func(l *traffic.Limits) {
				l.Windows.AllowedLateness = -10 * time.Second
			},
			want: []string{
				"traffic.WindowSize: invalid window config: " +
					"delay 30s and allowed lateness -10s must not be negative or overflow",
			},
		},
		{
			name: "a negative early fire period",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = -10 * time.Second
			},
			want: []string{"traffic.EarlyFirePeriod: -10s must be positive"},
		},
		{
			name: "zero window",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 0
			},
			want: []string{"traffic.WindowSize: invalid window config: window size 0s must be positive"},
		},
		{
			name: "early fire above the window renders as the config check does",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = 15 * time.Second
			},
			want: []string{"traffic.EarlyFirePeriod: 15s must not be above traffic.WindowSize (10s)"},
		},
		{
			name: "early fire is not compared with a window that already failed",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 7 * time.Second
				l.EarlyFirePeriod = 15 * time.Second
			},
			want: []string{"traffic.WindowSize: 7s must divide 1h0m0s without a remainder"},
		},
		{
			name: "no early fire",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = 0
			},
			want: []string{"traffic.EarlyFirePeriod: 0s must be positive"},
		},
		{
			name: "every capacity missing at once",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 0
				l.MaxEdges = -1
				l.MaxSeries = 0
			},
			want: []string{
				"traffic.MaxNodes: 0 must be positive",
				"traffic.MaxEdges: -1 must be positive",
				"traffic.MaxSeries: 0 must be positive",
			},
		},
		{
			name: "capacities past the engine",
			args: func(l *traffic.Limits) {
				l.MaxNodes = math.MaxInt
				l.MaxSeries = stream.MaxCapacity + 1
			},
			want: []string{
				"traffic.MaxNodes: 9223372036854775807 must not be above the engine capacity 16777216",
				"traffic.MaxSeries: 16777217 must not be above the engine capacity 16777216",
			},
		},
		{
			name: "nodes and edges that fit alone but not together",
			args: func(l *traffic.Limits) {
				l.MaxNodes = stream.MaxCapacity
				l.MaxEdges = 1
			},
			want: []string{
				"traffic.MaxEdges: 1 must not be above the engine capacity 16777216 left by traffic.MaxNodes (16777216)",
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
			want: []string{"cardinality.MaxPerService: 0 must be positive and fit the operation id space of 8 owners"},
		},
		{
			name: "operations per service past the id space of every node",
			args: func(l *traffic.Limits) {
				l.MaxPerService = math.MaxInt32
			},
			want: []string{
				"cardinality.MaxPerService: 2147483647 must be positive and fit the operation id space of 8 owners",
			},
		},
		{
			name: "operations per service are not judged against a broken node capacity",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 0
				l.MaxPerService = 0
			},
			want: []string{"traffic.MaxNodes: 0 must be positive"},
		},
		{
			name: "independent rules all report",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 7 * time.Second
				l.MaxSeries = 0
			},
			want: []string{
				"traffic.WindowSize: 7s must divide 1h0m0s without a remainder",
				"traffic.MaxSeries: 0 must be positive",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			tt.args(limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.Validate())); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestServedLimitsRefuseEveryValueOutsideTheServedRange(t *testing.T) {
	tests := []struct {
		name string
		args func(*traffic.Limits)
		want []string
	}{
		{
			name: "a window just below a second",
			args: func(l *traffic.Limits) {
				l.Windows.Size = time.Second - time.Nanosecond
			},
			want: []string{"traffic.WindowSize: 999.999999ms must not be below 1s"},
		},
		{
			name: "a window of a second",
			args: func(l *traffic.Limits) {
				l.Windows.Size = time.Second
			},
			want: nil,
		},
		{
			name: "a window of five minutes",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 5 * time.Minute
			},
			want: nil,
		},
		{
			name: "a window just above five minutes",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 5*time.Minute + time.Nanosecond
			},
			want: []string{"traffic.WindowSize: 5m0.000000001s must not be above 5m0s"},
		},
		{
			name: "a negative watermark delay",
			args: func(l *traffic.Limits) {
				l.Windows.Delay = -time.Nanosecond
			},
			want: []string{"traffic.WatermarkDelay: -1ns must not be below 0s"},
		},
		{
			name: "no watermark delay",
			args: func(l *traffic.Limits) {
				l.Windows.Delay = 0
			},
			want: nil,
		},
		{
			name: "a watermark delay of five minutes",
			args: func(l *traffic.Limits) {
				l.Windows.Delay = 5 * time.Minute
			},
			want: nil,
		},
		{
			name: "a watermark delay just above five minutes",
			args: func(l *traffic.Limits) {
				l.Windows.Delay = 5*time.Minute + time.Nanosecond
			},
			want: []string{"traffic.WatermarkDelay: 5m0.000000001s must not be above 5m0s"},
		},
		{
			name: "a negative allowed lateness",
			args: func(l *traffic.Limits) {
				l.Windows.AllowedLateness = -time.Nanosecond
			},
			want: []string{"traffic.AllowedLateness: -1ns must not be below 0s"},
		},
		{
			name: "no allowed lateness",
			args: func(l *traffic.Limits) {
				l.Windows.AllowedLateness = 0
			},
			want: nil,
		},
		{
			name: "an allowed lateness of ten minutes",
			args: func(l *traffic.Limits) {
				l.Windows.AllowedLateness = 10 * time.Minute
			},
			want: nil,
		},
		{
			name: "an allowed lateness just above ten minutes",
			args: func(l *traffic.Limits) {
				l.Windows.AllowedLateness = 10*time.Minute + time.Nanosecond
			},
			want: []string{"traffic.AllowedLateness: 10m0.000000001s must not be above 10m0s"},
		},
		{
			name: "no slack windows",
			args: func(l *traffic.Limits) {
				l.Windows.SlackWindows = 0
			},
			want: []string{"traffic.SlackWindows: 0 must not be below 1"},
		},
		{
			name: "one slack window",
			args: func(l *traffic.Limits) {
				l.Windows.SlackWindows = 1
			},
			want: nil,
		},
		{
			name: "sixteen slack windows",
			args: func(l *traffic.Limits) {
				l.Windows.SlackWindows = 16
			},
			want: nil,
		},
		{
			name: "seventeen slack windows",
			args: func(l *traffic.Limits) {
				l.Windows.SlackWindows = 17
			},
			want: []string{"traffic.SlackWindows: 17 must not be above 16"},
		},
		{
			name: "an early fire period just below 100ms",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = 100*time.Millisecond - time.Nanosecond
			},
			want: []string{"traffic.EarlyFirePeriod: 99.999999ms must not be below 100ms"},
		},
		{
			name: "an early fire period of 100ms",
			args: func(l *traffic.Limits) {
				l.EarlyFirePeriod = 100 * time.Millisecond
			},
			want: nil,
		},
		{
			name: "an early fire period of five minutes",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 5 * time.Minute
				l.EarlyFirePeriod = 5 * time.Minute
			},
			want: nil,
		},
		{
			name: "an early fire period just above five minutes",
			args: func(l *traffic.Limits) {
				l.Windows.Size = 5 * time.Minute
				l.EarlyFirePeriod = 5*time.Minute + time.Nanosecond
			},
			want: []string{"traffic.EarlyFirePeriod: 5m0.000000001s must not be above 5m0s"},
		},
		{
			name: "no nodes",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 0
			},
			want: []string{"traffic.MaxNodes: 0 must be positive"},
		},
		{
			name: "one node",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 1
				l.MaxPerService = 1
			},
			want: nil,
		},
		{
			name: "twenty thousand nodes",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 20_000
			},
			want: nil,
		},
		{
			name: "nodes above twenty thousand",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 20_001
			},
			want: []string{"traffic.MaxNodes: 20001 must not be above 20000"},
		},
		{
			name: "no edges",
			args: func(l *traffic.Limits) {
				l.MaxEdges = 0
			},
			want: []string{"traffic.MaxEdges: 0 must be positive"},
		},
		{
			name: "one edge",
			args: func(l *traffic.Limits) {
				l.MaxEdges = 1
			},
			want: nil,
		},
		{
			name: "a hundred thousand edges",
			args: func(l *traffic.Limits) {
				l.MaxEdges = 100_000
			},
			want: nil,
		},
		{
			name: "edges above a hundred thousand",
			args: func(l *traffic.Limits) {
				l.MaxEdges = 100_001
			},
			want: []string{"traffic.MaxEdges: 100001 must not be above 100000"},
		},
		{
			name: "no series",
			args: func(l *traffic.Limits) {
				l.MaxSeries = 0
			},
			want: []string{"traffic.MaxSeries: 0 must be positive"},
		},
		{
			name: "one series",
			args: func(l *traffic.Limits) {
				l.MaxSeries = 1
			},
			want: nil,
		},
		{
			name: "a million series",
			args: func(l *traffic.Limits) {
				l.MaxSeries = 1_000_000
			},
			want: nil,
		},
		{
			name: "series above a million",
			args: func(l *traffic.Limits) {
				l.MaxSeries = 1_000_001
			},
			want: []string{"traffic.MaxSeries: 1000001 must not be above 1000000"},
		},
		{
			name: "no operations per service",
			args: func(l *traffic.Limits) {
				l.MaxPerService = 0
			},
			want: []string{"cardinality.MaxPerService: 0 must be positive and fit the operation id space of 8 owners"},
		},
		{
			name: "one operation per service",
			args: func(l *traffic.Limits) {
				l.MaxPerService = 1
			},
			want: nil,
		},
		{
			name: "999 operations per service",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 1_000
				l.MaxPerService = 999
			},
			want: nil,
		},
		{
			name: "operations per service above 999",
			args: func(l *traffic.Limits) {
				l.MaxNodes = 2_000
				l.MaxPerService = 1_000
			},
			want: []string{"cardinality.MaxPerService: 1000 must not be above 999"},
		},
		{
			name: "a sketch budget of half the served floor",
			args: func(l *traffic.Limits) {
				l.SketchEntries = 1 << 19
			},
			want: []string{"sketch.MaxEntries: 524288 must not be below 1048576"},
		},
		{
			name: "a sketch budget at the served floor",
			args: func(l *traffic.Limits) {
				l.SketchEntries = 1 << 20
			},
			want: nil,
		},
		{
			name: "a sketch budget at the arena ceiling",
			args: func(l *traffic.Limits) {
				l.SketchEntries = 1 << 28
			},
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			limits.SketchEntries = sketch.MinServedEntries
			tt.args(limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.ValidateServed())); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
