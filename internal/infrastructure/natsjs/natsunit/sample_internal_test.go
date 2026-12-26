package natsunit

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

type linkCounters struct {
	streak         uint64
	writeNotDenied uint64
	silentPublish  uint64
}

func countedConn(feed linkCounters) *natsjs.Conn {
	conn := &natsjs.Conn{
		Publish: &natsjs.Link{},
		Feed:    &natsjs.Link{},
		Control: &natsjs.Link{},
	}
	conn.Feed.UnresolvedStreak.Store(feed.streak)
	conn.Feed.WriteNotDenied.Store(feed.writeNotDenied)
	conn.Publish.UnresolvedStreak.Store(feed.silentPublish)
	return conn
}

func TestTheConnSampleFlagsAnOpenWriteAndAStaleProbe(t *testing.T) {
	tests := []struct {
		name string
		args linkCounters
		want selfalert.Sample
	}{
		{
			name: "a quiet link",
			want: selfalert.Sample{
				Writes:      &selfalert.Writes{},
				WriteRights: &selfalert.WriteRights{},
			},
		},
		{
			name: "one unanswered probe short of stale",
			args: linkCounters{
				streak: natsjs.StaleStreak - 1,
			},
		},
		{
			name: "unanswered probes reaching stale",
			args: linkCounters{
				streak: natsjs.StaleStreak,
			},
			want: selfalert.Sample{
				Writes: &selfalert.Writes{
					ProbeStale: true,
				},
			},
		},
		{
			name: "unanswered probes past stale",
			args: linkCounters{
				streak: natsjs.StaleStreak + 1,
			},
			want: selfalert.Sample{
				Writes: &selfalert.Writes{
					ProbeStale: true,
				},
			},
		},
		{
			name: "one open write",
			args: linkCounters{
				writeNotDenied: 1,
			},
			want: selfalert.Sample{
				Writes: &selfalert.Writes{},
				WriteRights: &selfalert.WriteRights{
					NotDenied: true,
				},
			},
		},
		{
			name: "one open write while another link does not answer",
			args: linkCounters{
				writeNotDenied: 1,
				silentPublish:  1,
			},
			want: selfalert.Sample{
				WriteRights: &selfalert.WriteRights{
					NotDenied: true,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conns := &Conns{
				conn: countedConn(tt.args),
			}
			got := selfalert.Sample{}

			conns.asLayer().Sample(t.Context(), &got)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("sample (-want +got):\n%s", diff)
			}
		})
	}
}
