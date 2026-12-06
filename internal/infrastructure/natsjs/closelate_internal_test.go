package natsjs

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

func TestALateDialWithoutAConnectionWaitsForNoClosedCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		neverClosed := make(chan struct{})
		started := time.Now()

		closeLate(nil, neverClosed)

		if diff := cmp.Diff(time.Duration(0), time.Since(started)); diff != "" {
			t.Errorf("closeLate waited (-want +got):\n%s", diff)
		}
	})
}

func TestALateConnectionWithoutAClosedCallbackIsClosedWithoutWaiting(t *testing.T) {
	nc, err := nats.Connect(natsjstest.StartWithoutJetStream(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	started := time.Now()

	closeLate(nc, nil)

	waited := time.Since(started)
	if !nc.IsClosed() || waited >= closedCallbackWait {
		t.Errorf("closeLate: closed %t after %s, want closed before %s", nc.IsClosed(), waited, closedCallbackWait)
	}
}
