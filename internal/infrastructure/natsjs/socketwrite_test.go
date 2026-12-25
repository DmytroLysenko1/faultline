package natsjs_test

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	stalledSubject    = "stalled.write"
	smallWriteBytes   = 200
	proposalBytes     = 14 << 10
	largestWriteBytes = 1 << 20
	quickLooks        = 1000
)

func TestTheWriteBudgetNeedsThisMuchOfTheLink(t *testing.T) {
	budget := dial(t, natsjstest.Start(t, singleNode)).Publish.NATS.Opts.FlusherTimeout
	tests := []struct {
		name string
		args int64
		want int64
	}{
		{
			name: "a checkpoint chunk",
			args: checkpoint.ChunkMessageBytes(),
			want: 1_050_624,
		},
		{
			name: "the largest journal record",
			args: natsjs.PayloadNeed(),
			want: 3_147_776,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := int64(float64(tt.args) / budget.Seconds())

			difftest.Assert(t, "slowest link in bytes a second", tt.want, got)
		})
	}
}

func TestEveryLinkCutsAWriteBeforeItsPublishGivesUp(t *testing.T) {
	for _, link := range dial(t, natsjstest.Start(t, singleNode)).Links() {
		if budget := link.NATS.Opts.FlusherTimeout; budget <= 0 || budget >= journal.MaxPublishTimeout {
			t.Errorf("%s cuts a write after %v, want less than the %v of a publish",
				link.NATS.Opts.Name, budget, journal.MaxPublishTimeout)
		}
	}
}

func TestAWriteEndsWhenTheServerStopsReading(t *testing.T) {
	tests := []struct {
		name string
		args int
	}{
		{
			name: "writes of 200 B",
			args: smallWriteBytes,
		},
		{
			name: "writes of 14 KiB",
			args: proposalBytes,
		},
		{
			name: "writes of 1 MiB",
			args: largestWriteBytes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			link := dialURLs(t, []string{stalledOnce(t)}).Publish

			writeUntilCut(t, link, make([]byte, tt.args))

			waittest.Eventually(t, "the connection cuts the stuck write and comes back", func() bool {
				return link.Reconnects.Load() > 0
			})
			ctx, cancel := context.WithTimeout(t.Context(), publishBudget)
			defer cancel()
			if err := link.NATS.FlushWithContext(ctx); err != nil {
				t.Errorf("Flush on the returned connection: %v", err)
			}
		})
	}
}

func stalledOnce(t *testing.T) string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, natsjstest.Start(t, singleNode).URLs()[0])
	proxy.StallFirstOn(stalledSubject)
	return proxy.URL()
}

func writeUntilCut(t *testing.T, link *natsjs.Link, payload []byte) {
	t.Helper()
	var writer sync.WaitGroup
	t.Cleanup(writer.Wait)
	ctx := t.Context()
	writer.Go(func() {
		for ctx.Err() == nil && link.Disconnects.Load() == 0 {
			if err := link.NATS.Publish(stalledSubject, payload); err != nil {
				t.Logf("write cut: %v", err)
			}
			awaitWritten(link.NATS)
		}
	})
}

func awaitWritten(nc *nats.Conn) {
	for range quickLooks {
		if written(nc) {
			return
		}
		runtime.Gosched()
	}
	looks := time.NewTicker(waittest.Poll)
	defer looks.Stop()
	for !written(nc) {
		<-looks.C
	}
}

func written(nc *nats.Conn) bool {
	waiting, err := nc.Buffered()
	return err != nil || waiting == 0
}
