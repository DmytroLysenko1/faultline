package natsjs

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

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
	synctest.Test(t, func(t *testing.T) {
		nc := natsjstest.ConnectSilent(t).NATS
		started := time.Now()

		closeLate(nc, nil)

		if waited := time.Since(started); !nc.IsClosed() || waited != 0 {
			t.Errorf("closeLate: closed %t after %s, want closed without a wait", nc.IsClosed(), waited)
		}
	})
}
