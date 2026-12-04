package natsjs_test

import (
	"context"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const linkDrainTimeout = 300 * time.Millisecond

func TestEveryLinkDrainsWithinTheAdaptersOwnDrainTimeout(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	conn := dial(t, cluster)
	for index, link := range conn.Links() {
		if got := link.NATS.Opts.DrainTimeout; got != linkDrainTimeout {
			t.Errorf("link %d drain timeout = %s, want %s", index, got, linkDrainTimeout)
		}
	}
}

func TestCloseByACancelledCallerStillClosesEveryLink(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	conn := dial(t, cluster)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := conn.Close(ctx); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
	for index, link := range conn.Links() {
		if !link.NATS.IsClosed() {
			t.Errorf("link %d is still open after Close", index)
		}
	}
}
