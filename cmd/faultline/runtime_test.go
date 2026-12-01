package main

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

func TestAPartitionTimesItsLeaseStoreAndFeedOnAMonotonicClock(t *testing.T) {
	unit := newPartitionUnit(testPartitionConfig(t), nil, &memgraph.Store{}, nil, testLogger(&logBuffer{}))
	unit.clock = clocktest.Fixed{
		At: time.Unix(0, 0),
	}
	unit.lease = &lease.Lease{
		Epoch: 1,
	}
	tests := []struct {
		name string
		args func() wallClock
		want bool
	}{
		{
			name: "lease",
			args: func() wallClock {
				return unit.runtime
			},
			want: true,
		},
		{
			name: "checkpoint store",
			args: func() wallClock {
				return unit.storeOptions().Clock
			},
			want: true,
		},
		{
			name: "feed",
			args: func() wallClock {
				return unit.readOptions().Clock
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := tt.args().Now()

			if diff := cmp.Diff(tt.want, now != now.Round(0)); diff != "" {
				t.Errorf("the clock keeps a monotonic reading (-want +got):\n%s", diff)
			}
		})
	}
}
