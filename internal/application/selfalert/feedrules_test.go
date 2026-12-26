package selfalert_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
)

func TestEachJournalCounterRaisesItsOwnAlertAndClearsAfterTwoQuietReports(t *testing.T) {
	tests := []struct {
		name string
		args selfalert.Feed
		want string
	}{
		{
			name: "records missing from the sequence",
			args: selfalert.Feed{
				GapRecords: 2,
			},
			want: "journal.sequence_gap",
		},
		{
			name: "records set aside as unreadable",
			args: selfalert.Feed{
				PoisonRecords: 1,
			},
			want: "journal.poison_records",
		},
		{
			name: "heartbeat conflicts nobody could read",
			args: selfalert.Feed{
				ConflictsUnread: 1,
			},
			want: "journal.heartbeat_conflict_unread",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grown := selfalert.Sample{
				Feed: &tt.args,
			}
			got := replay([]selfalert.Sample{
				{
					Feed: &selfalert.Feed{},
				},
				grown,
				grown,
				grown,
			})
			want := [][]outcome{nil, raised(tt.want), nil, cleared(tt.want, false)}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("transitions per report (-want +got):\n%s", diff)
			}
		})
	}
}
