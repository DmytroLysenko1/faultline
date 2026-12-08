package matcher_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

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
			want: []string{"matcher.TombstoneTTL: 20s must not be below matcher.TTL (30s)"},
		},
		{
			name: "a negative pairing ttl",
			args: func(l *matcher.Limits) {
				l.TTL = -10 * time.Second
			},
			want: []string{"matcher.TTL: -10s must be positive"},
		},
		{
			name: "a negative tombstone ttl",
			args: func(l *matcher.Limits) {
				l.TombstoneTTL = -10 * time.Second
			},
			want: []string{"matcher.TombstoneTTL: -10s must not be below matcher.TTL (10s)"},
		},
		{
			name: "zero pairing ttl",
			args: func(l *matcher.Limits) {
				l.TTL = 0
			},
			want: []string{"matcher.TTL: 0s must be positive"},
		},
		{
			name: "zero max pending",
			args: func(l *matcher.Limits) {
				l.MaxPending = 0
			},
			want: []string{"matcher.MaxPending: 0 must be positive"},
		},
		{
			name: "zero max tombstones",
			args: func(l *matcher.Limits) {
				l.MaxTombstones = 0
			},
			want: []string{"tombstone.MaxTombstones: 0 must be positive"},
		},
		{
			name: "every broken rule at once, without a bound on a field that failed",
			args: func(l *matcher.Limits) {
				l.TTL = -time.Second
				l.MaxPending = -1
				l.TombstoneTTL = -2 * time.Second
				l.MaxTombstones = -1
			},
			want: []string{
				"matcher.TTL: -1s must be positive",
				"matcher.MaxPending: -1 must be positive",
				"tombstone.MaxTombstones: -1 must be positive",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			tt.args(&limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.Validate())); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestServedLimitsRefuseEveryValueOutsideTheServedRange(t *testing.T) {
	tests := []struct {
		name string
		args func(*matcher.Limits)
		want []string
	}{
		{
			name: "pairing ttl just below a second",
			args: func(l *matcher.Limits) {
				l.TTL = time.Second - time.Nanosecond
			},
			want: []string{"matcher.TTL: 999.999999ms must not be below 1s"},
		},
		{
			name: "pairing ttl of a second",
			args: func(l *matcher.Limits) {
				l.TTL = time.Second
			},
			want: nil,
		},
		{
			name: "pairing ttl of five minutes",
			args: func(l *matcher.Limits) {
				l.TTL = 5 * time.Minute
				l.TombstoneTTL = 5 * time.Minute
			},
			want: nil,
		},
		{
			name: "pairing ttl just above five minutes",
			args: func(l *matcher.Limits) {
				l.TTL = 5*time.Minute + time.Nanosecond
				l.TombstoneTTL = 10 * time.Minute
			},
			want: []string{"matcher.TTL: 5m0.000000001s must not be above 5m0s"},
		},
		{
			name: "zero pending halves",
			args: func(l *matcher.Limits) {
				l.MaxPending = 0
			},
			want: []string{"matcher.MaxPending: 0 must be positive"},
		},
		{
			name: "one pending half",
			args: func(l *matcher.Limits) {
				l.MaxPending = 1
			},
			want: nil,
		},
		{
			name: "a million pending halves",
			args: func(l *matcher.Limits) {
				l.MaxPending = 1_000_000
			},
			want: nil,
		},
		{
			name: "pending halves above a million",
			args: func(l *matcher.Limits) {
				l.MaxPending = 1_000_001
			},
			want: []string{"matcher.MaxPending: 1000001 must not be above 1000000"},
		},
		{
			name: "tombstone ttl just below a second",
			args: func(l *matcher.Limits) {
				l.TTL = time.Second
				l.TombstoneTTL = time.Second - time.Nanosecond
			},
			want: []string{"matcher.TombstoneTTL: 999.999999ms must not be below 1s"},
		},
		{
			name: "tombstone ttl of a second",
			args: func(l *matcher.Limits) {
				l.TTL = time.Second
				l.TombstoneTTL = time.Second
			},
			want: nil,
		},
		{
			name: "tombstone ttl of ten minutes",
			args: func(l *matcher.Limits) {
				l.TombstoneTTL = 10 * time.Minute
			},
			want: nil,
		},
		{
			name: "tombstone ttl just above ten minutes",
			args: func(l *matcher.Limits) {
				l.TombstoneTTL = 10*time.Minute + time.Nanosecond
			},
			want: []string{"matcher.TombstoneTTL: 10m0.000000001s must not be above 10m0s"},
		},
		{
			name: "zero tombstones",
			args: func(l *matcher.Limits) {
				l.MaxTombstones = 0
			},
			want: []string{"tombstone.MaxTombstones: 0 must be positive"},
		},
		{
			name: "one tombstone",
			args: func(l *matcher.Limits) {
				l.MaxTombstones = 1
			},
			want: nil,
		},
		{
			name: "five million tombstones",
			args: func(l *matcher.Limits) {
				l.MaxTombstones = 5_000_000
			},
			want: nil,
		},
		{
			name: "tombstones above five million",
			args: func(l *matcher.Limits) {
				l.MaxTombstones = 5_000_001
			},
			want: []string{"tombstone.MaxTombstones: 5000001 must not be above 5000000"},
		},
		{
			name: "a tombstone ttl below the pairing ttl inside both ranges",
			args: func(l *matcher.Limits) {
				l.TTL = 30 * time.Second
				l.TombstoneTTL = 20 * time.Second
			},
			want: []string{"matcher.TombstoneTTL: 20s must not be below matcher.TTL (30s)"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			tt.args(&limits)
			if diff := cmp.Diff(tt.want, fielderrtest.Render(limits.ValidateServed())); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
