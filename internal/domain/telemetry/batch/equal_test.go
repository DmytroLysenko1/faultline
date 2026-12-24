package batch_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
)

func TestBatchEqualDistinguishesHeartbeatEveryTimeAndSpans(t *testing.T) {
	at := time.Unix(5, 0)
	data := func(t *testing.T) batch.Batch {
		return mustBatch(t, at, spanEndingAt(t, 1, 2*time.Second))
	}
	tests := []struct {
		Name string
		Args func(t *testing.T) (batch.Batch, batch.Batch)
		Want bool
	}{
		{Name: "same data batch", Args: func(t *testing.T) (batch.Batch, batch.Batch) {
			return data(t), data(t)
		},
			Want: true},
		{Name: "heartbeat versus an empty data batch", Args: func(*testing.T) (batch.Batch, batch.Batch) {
			pulse := batch.Heartbeat(batch.AtOnce(at))
			empty := batch.Batch{
				Times: pulse.Times,
			}
			return pulse, empty
		}},
		{Name: "another receive time", Args: func(t *testing.T) (batch.Batch, batch.Batch) {
			receivedLater := data(t)
			receivedLater.ReceivedAt = at.Add(time.Second)
			return data(t), receivedLater
		}},
		{Name: "another journal stamp", Args: func(t *testing.T) (batch.Batch, batch.Batch) {
			stampedLater := data(t)
			stampedLater.StampedAt = at.Add(time.Second)
			return data(t), stampedLater
		}},
		{Name: "another writer time", Args: func(t *testing.T) (batch.Batch, batch.Batch) {
			writtenLater := data(t)
			writtenLater.WrittenAt = at.Add(time.Second)
			return data(t), writtenLater
		}},
		{Name: "another span", Args: func(t *testing.T) (batch.Batch, batch.Batch) {
			return data(t), mustBatch(t, at, spanEndingAt(t, 2, 2*time.Second))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			left, right := tt.Args(t)
			got := [2]bool{left.Equal(&right), cmp.Diff(&left, &right) == ""}
			if diff := cmp.Diff([2]bool{tt.Want, tt.Want}, got); diff != "" {
				t.Errorf("[Equal, cmp.Diff empty] mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
