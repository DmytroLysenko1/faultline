package processing_test

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestTheLagThresholdAllowsTheDelayTheIdleGapAndOneFire(t *testing.T) {
	limits := topology.Limits{
		EarlyFirePeriod: 30 * time.Second,
	}
	limits.Windows.Delay = 31 * time.Second
	difftest.Assert(t, "longest watermark lag", 96*time.Second, processing.LongestWatermarkLag(&limits, 5*time.Second))
}

func TestLongestUnsecuredCoversTheExtremeSettings(t *testing.T) {
	type args struct {
		interval time.Duration
		step     time.Duration
		cycle    time.Duration
	}
	const (
		processorCycle = 25_500 * time.Millisecond
		longestCycle   = 2 * time.Minute
	)
	tests := []struct {
		name string
		args args
		want time.Duration
	}{
		{
			name: "the default settings stay on the floor",
			args: args{
				interval: 10 * time.Second,
				step:     time.Second,
				cycle:    processorCycle,
			},
			want: time.Minute,
		},
		{
			name: "without checkpoints there is only the floor",
			args: args{
				step:  time.Second,
				cycle: longestCycle,
			},
			want: time.Minute,
		},
		{
			name: "the shortest interval is refused once a second while one upload runs",
			args: args{
				interval: time.Second,
				step:     time.Second,
				cycle:    longestCycle,
			},
			want: 242 * time.Second,
		},
		{
			name: "the longest interval",
			args: args{
				interval: time.Minute,
				step:     time.Second,
				cycle:    processorCycle,
			},
			want: 86_500 * time.Millisecond,
		},
		{
			name: "an upload of exactly two intervals is refused twice",
			args: args{
				interval: time.Minute,
				step:     5 * time.Second,
				cycle:    longestCycle,
			},
			want: 250 * time.Second,
		},
		{
			name: "an upload a moment longer than two intervals is refused a third time",
			args: args{
				interval: time.Minute,
				step:     5 * time.Second,
				cycle:    longestCycle + time.Nanosecond,
			},
			want: 305*time.Second + 2*time.Nanosecond,
		},
		{
			name: "an upload longer than two intervals is refused three times",
			args: args{
				interval: 59 * time.Second,
				step:     time.Second,
				cycle:    longestCycle,
			},
			want: 300 * time.Second,
		},
		{
			name: "the slowest graph step",
			args: args{
				interval: time.Minute,
				step:     5 * time.Minute,
				cycle:    longestCycle,
			},
			want: 600 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := processing.LongestUnsecured(tt.args.interval, tt.args.step, tt.args.cycle)
			difftest.Assert(t, "longest unsecured", tt.want, got)
		})
	}
}
