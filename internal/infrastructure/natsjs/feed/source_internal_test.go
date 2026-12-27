package feed

import (
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestOnlyRecordsThatLieThereAtOpenAreReplayed(t *testing.T) {
	type replayed struct {
		Through uint64
		Done    bool
	}
	tests := []struct {
		name string
		args identity
		want replayed
	}{
		{
			name: "a first start on a journal purged to its end",
			args: identity{
				Created: streamCreated(),
				First:   9,
				Last:    8,
			},
			want: replayed{
				Through: 8,
				Done:    true,
			},
		},
		{
			name: "one record is left",
			args: identity{
				Created: streamCreated(),
				First:   8,
				Last:    8,
				Msgs:    1,
			},
			want: replayed{
				Through: 8,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := open(t, &Start{}, testOptions(), &fakeStream{
				atOpen: tt.args,
			})

			var got replayed
			got.Through, got.Done = h.feed.Replayed()

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("replayed (-want +got):\n%s", diff)
			}
		})
	}
}
