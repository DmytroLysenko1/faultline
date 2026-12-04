package matcher_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

var matcherEnv = fielderrtest.Names{
	matcher.FieldTTL:             "PAIRING_TTL",
	matcher.FieldMaxPending:      "PAIRING_MAX_PENDING",
	matcher.FieldTombstoneTTL:    "TOMBSTONE_TTL",
	tombstone.FieldMaxTombstones: "TOMBSTONE_MAX",
}

func TestLimitsReportEveryBrokenRuleAgainstItsField(t *testing.T) {
	tests := []struct {
		name string
		args func(*matcher.Limits)
		want []string
	}{
		{
			name: "valid",
			args: func(*matcher.Limits) {},
			want: nil,
		},
		{
			name: "tombstone ttl equal to pairing ttl",
			args: func(l *matcher.Limits) {
				l.TombstoneTTL = l.TTL
			},
			want: nil,
		},
		{
			name: "tombstone ttl below pairing ttl renders as the config check does",
			args: func(l *matcher.Limits) {
				l.TTL = 30 * time.Second
				l.TombstoneTTL = 20 * time.Second
			},
			want: []string{"TOMBSTONE_TTL: 20s must not be below PAIRING_TTL (30s)"},
		},
		{
			name: "zero pairing ttl",
			args: func(l *matcher.Limits) {
				l.TTL = 0
			},
			want: []string{"PAIRING_TTL: 0s must be positive"},
		},
		{
			name: "zero max pending",
			args: func(l *matcher.Limits) {
				l.MaxPending = 0
			},
			want: []string{"PAIRING_MAX_PENDING: 0 must be positive"},
		},
		{
			name: "zero max tombstones",
			args: func(l *matcher.Limits) {
				l.MaxTombstones = 0
			},
			want: []string{"TOMBSTONE_MAX: 0 must be positive"},
		},
		{
			name: "every broken rule at once",
			args: func(l *matcher.Limits) {
				l.TTL = -time.Second
				l.MaxPending = -1
				l.TombstoneTTL = -2 * time.Second
				l.MaxTombstones = -1
			},
			want: []string{
				"PAIRING_TTL: -1s must be positive",
				"PAIRING_MAX_PENDING: -1 must be positive",
				"TOMBSTONE_TTL: -2s must not be below PAIRING_TTL (-1s)",
				"TOMBSTONE_MAX: -1 must be positive",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			tt.args(&limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.Validate(), matcherEnv)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
