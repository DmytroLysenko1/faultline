package natsunit

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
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
		args string
		want int64
	}{
		{
			name: "the ingester's journal on the publish link",
			args: rights.IngesterName,
			want: connectionsHeapInBytes + journalWriteBuffer,
		},
		{
			name: "the processor's chunks on publish and dead letters on feed",
			args: rights.ProcessorName,
			want: connectionsHeapInBytes + chunkWriteBuffer + journalWriteBuffer,
		},
		{
			name: "all shares the publish link and counts only its largest write",
			args: rights.AllName,
			want: connectionsHeapInBytes + journalWriteBuffer + journalWriteBuffer,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, conns, err := ConnLayer(&ConnConfig{
				NATS: natsunittest.Settings(t, rightstest.ConnOptions(t, tt.args, loopbackURL)),
				Role: tt.args,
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

func TestAConnLayerOfAnUnknownRoleIsRefusedAtConstruction(t *testing.T) {
	tests := []struct {
		name string
		args string
	}{
		{
			name: "no role",
		},
		{
			name: "a user that runs no role",
			args: rights.ProvisionerName,
		},
		{
			name: "a name nobody runs",
			args: "admin",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			layer, conns, err := ConnLayer(&ConnConfig{
				Role: tt.args,
			}, nil)
			difftest.Assert(t, "no layer, no conns, the refusal", []any{"", true, true}, []any{
				layer.Name,
				conns == nil,
				errors.Is(err, rights.ErrUnknownRole),
			})
		})
	}
}

func TestEachLinkWriteIsTheLargestMessageItsWriterPublishes(t *testing.T) {
	difftest.Assert(t, "journal writes", []linkWrite{
		{
			Link:  writePublish,
			Bytes: journalMessageInBytes,
		},
	}, journalWrites())
	difftest.Assert(t, "chunk message bytes", chunkMessageBytes, checkpoint.ChunkMessageBytes())
	difftest.Assert(t, "dead letter bytes", journalMessageInBytes, feed.DeadLetterBytes())
}
