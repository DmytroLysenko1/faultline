package topology_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

var topologyEnv = fielderrtest.Names{
	matcher.FieldTTL:             "PAIRING_TTL",
	matcher.FieldTombstoneTTL:    "TOMBSTONE_TTL",
	traffic.FieldWindowSize:      "WINDOW_SIZE",
	traffic.FieldEarlyFirePeriod: "EARLY_FIRE_PERIOD",
	sketch.FieldMaxEntries:       "SKETCH_MAX_ENTRIES",
}

func TestTopologyLimitsReportTheRulesOfEveryOwner(t *testing.T) {
	tests := []struct {
		name string
		args func(*topology.Limits)
		want []string
	}{
		{
			name: "valid",
			args: func(*topology.Limits) {},
			want: nil,
		},
		{
			name: "pairing rule",
			args: func(l *topology.Limits) {
				l.PairingTTL = 30 * time.Second
				l.TombstoneTTL = 20 * time.Second
			},
			want: []string{"TOMBSTONE_TTL: 20s must not be below PAIRING_TTL (30s)"},
		},
		{
			name: "traffic rule",
			args: func(l *topology.Limits) {
				l.Windows.Size = 7 * time.Second
			},
			want: []string{"WINDOW_SIZE: 7s must divide 1h0m0s without a remainder"},
		},
		{
			name: "sketch rule",
			args: func(l *topology.Limits) {
				l.SketchEntries = 3000000
			},
			want: []string{"SKETCH_MAX_ENTRIES: 3000000 must be a power of two"},
		},
		{
			name: "one rule of each owner at once",
			args: func(l *topology.Limits) {
				l.PairingTTL = 30 * time.Second
				l.TombstoneTTL = 20 * time.Second
				l.Windows.Size = 7 * time.Second
				l.SketchEntries = 3000000
			},
			want: []string{
				"TOMBSTONE_TTL: 20s must not be below PAIRING_TTL (30s)",
				"WINDOW_SIZE: 7s must divide 1h0m0s without a remainder",
				"SKETCH_MAX_ENTRIES: 3000000 must be a power of two",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := builderLimits()
			tt.args(limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.Validate(), topologyEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestServedTopologyLimitsReportTheServedRangeOfEveryOwner(t *testing.T) {
	tests := []struct {
		name string
		args func(*topology.Limits)
		want []string
	}{
		{
			name: "valid",
			args: func(*topology.Limits) {},
			want: nil,
		},
		{
			name: "one range of each owner at once",
			args: func(l *topology.Limits) {
				l.PairingTTL = 6 * time.Minute
				l.TombstoneTTL = 10 * time.Minute
				l.Windows.Size = 10 * time.Minute
			},
			want: []string{
				"PAIRING_TTL: 6m0s must not be above 5m0s",
				"WINDOW_SIZE: 10m0s must not be above 5m0s",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := builderLimits()
			limits.SketchEntries = sketch.MinServedEntries
			tt.args(limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.ValidateServed(), topologyEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
