package checkpoint

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
)

func TestTheBoundaryIsAnOptionalHeader(t *testing.T) {
	t.Run("an image of the binary before the header", func(t *testing.T) {
		meta, err := decodeMeta(headersOf(&storedObject{
			epoch:    testEpoch,
			position: 3,
		}))
		if err != nil {
			t.Fatalf("decodeMeta: %v", err)
		}
		if meta.Position.Sequence != 3 {
			t.Errorf("the image is through %d, want 3", meta.Position.Sequence)
		}
	})
	t.Run("rollback", func(t *testing.T) {
		written := headersOf(&storedObject{
			epoch:    testEpoch,
			position: 3,
		})
		meta, _ := decodeMeta(written)
		if meta.Continuity.Known() {
			t.Errorf("without the header the boundary reads as %+v, want an unknown one", meta.Continuity)
		}
	})
	t.Run("an unknown boundary writes no header", func(t *testing.T) {
		headers := encodeMeta(&processing.CheckpointMeta{
			ReceivedAt: telemetrytest.At(0),
		})
		if got, written := headers[headerWindows]; written {
			t.Errorf("%s = %q, want no such header", headerWindows, got)
		}
	})
}

func quietLife(t *testing.T, builder *topology.Builder, from, until int) {
	t.Helper()
	for second := from; second < until; second += 5 {
		if second > 1000 && second < 1100 {
			continue
		}
		builder.HeardAt(telemetrytest.At(second))
		builder.Apply(new(batch.Heartbeat(batch.AtOnce(telemetrytest.At(second)))))
	}
}

func TestTheWindowsHeaderKeepsItsPauses(t *testing.T) {
	first := processingtest.NewBuilder(t)
	first.RestartAt(telemetrytest.At(0))
	quietLife(t, first, 0, 1105)

	read, err := decodeMeta(encodeMeta(&processing.CheckpointMeta{
		Continuity: first.Continuity(),
	}))
	if err != nil {
		t.Fatalf("decodeMeta: %v", err)
	}
	log := &topologytest.WindowLog{}
	second := processingtest.NewBuilder(t, topology.WithWindowSink(log))
	second.Continue(read.Continuity)
	quietLife(t, second, 1105, 1400)

	var named []int
	for _, window := range log.Windows {
		if !window.Silent.From.Equal(telemetrytest.At(1000)) || !window.Silent.Until.Equal(telemetrytest.At(1100)) {
			continue
		}
		for from := window.From; from.Before(window.To); from = from.Add(10 * time.Second) {
			named = append(named, int(from.Sub(telemetrytest.At(0)).Seconds()))
		}
	}
	want := []int{1040, 1050, 1060, 1070, 1080, 1090, 1100, 1110, 1120, 1130}
	if diff := cmp.Diff(want, named); diff != "" {
		t.Errorf("windows with the pause of the life before (-want +got):\n%s", diff)
	}
}

func TestAMalformedWindowsHeaderIsCorrupt(t *testing.T) {
	tests := []struct {
		name string
		args string
		want error
	}{
		{
			name: "empty",
			args: "",
			want: errOddInstants,
		},
		{
			name: "one instant",
			args: "5",
			want: errOddInstants,
		},
		{
			name: "half a pause",
			args: "5,9,6",
			want: errOddInstants,
		},
		{
			name: "a word",
			args: "5,later",
			want: strconv.ErrSyntax,
		},
		{
			name: "a leading zero",
			args: "05,7",
			want: errBadHeader,
		},
		{
			name: "a sign",
			args: "+5,7",
			want: strconv.ErrSyntax,
		},
		{
			name: "a space",
			args: "5, 7",
			want: strconv.ErrSyntax,
		},
		{
			name: "a comma at the end",
			args: "5,7,",
			want: errOddInstants,
		},
		{
			name: "another separator",
			args: "5-7",
			want: errOddInstants,
		},
		{
			name: "beyond the clock",
			args: "5,9223372036854775808",
			want: strconv.ErrRange,
		},
		{
			name: "an unknown start",
			args: "0,7",
			want: errBadHeader,
		},
		{
			name: "heard before the start",
			args: "7,5",
			want: errBadHeader,
		},
		{
			name: "an empty pause",
			args: "5,9,6,6",
			want: errBadHeader,
		},
		{
			name: "a pause backwards",
			args: "5,9,8,6",
			want: errBadHeader,
		},
		{
			name: "a pause that ends after the last export",
			args: "5,9,6,10",
			want: errBadHeader,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := headersOf(&storedObject{
				epoch:    testEpoch,
				position: 3,
			})
			headers[headerWindows] = []string{tt.args}

			meta, err := decodeMeta(headers)

			if !errors.Is(err, errCorrupt) || !errors.Is(err, errBadHeader) || !errors.Is(err, tt.want) {
				t.Errorf("decodeMeta(%q) = %+v, %v, want %v because of %v", tt.args, meta.Continuity, err, errCorrupt, tt.want)
			}
		})
	}
}
