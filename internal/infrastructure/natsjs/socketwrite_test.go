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
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	stalledSubject    = "stalled.write"
	smallWriteBytes   = 200
	proposalBytes     = 14 << 10
	largestWriteBytes = 1 << 20
	slowestLinkRate   = 1 << 20
)

func TestAWriteBudgetCarriesACheckpointChunkAndEndsWithAPublish(t *testing.T) {
	conn := dial(t, natsjstest.Start(t, singleNode))
	chunkNeeds := time.Duration(checkpoint.ChunkMessageBytes()/slowestLinkRate) * time.Second

	for _, link := range conn.Links() {
		budget := link.NATS.Opts.FlusherTimeout
		if budget < chunkNeeds || budget > journal.MaxPublishTimeout {
			t.Errorf("%s cuts a write after %v, want between %v of a chunk and %v of a publish",
				link.NATS.Opts.Name, budget, chunkNeeds, journal.MaxPublishTimeout)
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
	for {
		waiting, err := nc.Buffered()
		if err != nil || waiting == 0 {
			return
		}
		runtime.Gosched()
	}
}
