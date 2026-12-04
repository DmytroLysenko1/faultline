package natsunit

import (
	"errors"
	"fmt"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const (
	journalMessageInBytes  int64 = 6_295_552
	chunkMessageBytes      int64 = 2_101_248
	journalWriteBuffer     int64 = 7_915_520
	chunkWriteBuffer       int64 = 2_672_640
	connectionsHeapInBytes int64 = 1_048_576
	loopbackURL                  = "nats://127.0.0.1:4222"
)

func TestTheConnLayerCountsOneWriteBufferPerLinkForItsLargestWrite(t *testing.T) {
	tests := []struct {
		name string
		args []Write
		want int64
	}{
		{
			name: "the ingester's journal on the publish link",
			args: JournalWrites(),
			want: connectionsHeapInBytes + journalWriteBuffer,
		},
		{
			name: "the processor's chunks on publish and dead letters on feed",
			args: PartitionWrites(),
			want: connectionsHeapInBytes + chunkWriteBuffer + journalWriteBuffer,
		},
		{
			name: "all shares the publish link and counts only its largest write",
			args: append(JournalWrites(), PartitionWrites()...),
			want: connectionsHeapInBytes + journalWriteBuffer + journalWriteBuffer,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, conns, err := ConnLayer(&ConnConfig{
				NATS:   *rightstest.ConnOptions(t, rights.IngesterName, loopbackURL),
				Writes: tt.args,
			}, nil)
			if err != nil {
				t.Fatalf("ConnLayer: %v", err)
			}
			difftest.Assert(t, "contributions", []membudget.Contribution{
				{
					Name:  "nats connections",
					Bytes: tt.want,
				},
			}, conns.contributions())
		})
	}
}

func TestAConnLayerWithoutWritesIsRefusedAtConstruction(t *testing.T) {
	tests := []struct {
		name string
		args []Write
	}{
		{
			name: "nil writes",
			args: nil,
		},
		{
			name: "empty writes",
			args: []Write{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			layer, conns, err := ConnLayer(&ConnConfig{
				Writes: tt.args,
			}, nil)
			difftest.Assert(t, "no layer, no conns, the refusal", []any{"", true, true}, []any{
				layer.Name,
				conns == nil,
				errors.Is(err, ErrNoWrites),
			})
		})
	}
}

func TestAConnLayerWithAnInvalidNATSConfigIsRefusedAtConstruction(t *testing.T) {
	options := rightstest.ConnOptions(t, rights.IngesterName, loopbackURL)
	options.Clock = nil

	layer, conns, err := ConnLayer(&ConnConfig{
		NATS:   *options,
		Writes: JournalWrites(),
	}, nil)

	difftest.Assert(t, "no layer, no conns, the config error", []any{"", true, "a clock is required"}, []any{
		layer.Name,
		conns == nil,
		fmt.Sprint(err),
	})
}

func TestEachLinkWriteIsTheLargestMessageItsWriterPublishes(t *testing.T) {
	difftest.Assert(t, "journal writes", []Write{
		{
			Link:  WritePublish,
			Bytes: journalMessageInBytes,
		},
	}, JournalWrites())
	difftest.Assert(t, "chunk message bytes", chunkMessageBytes, checkpoint.ChunkMessageBytes())
	difftest.Assert(t, "dead letter bytes", journalMessageInBytes, feed.DeadLetterBytes())
}
