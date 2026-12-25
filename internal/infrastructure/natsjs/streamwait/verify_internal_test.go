package streamwait

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func silentConn(t *testing.T) *natsjs.Conn {
	t.Helper()
	return &natsjs.Conn{
		Control: &natsjs.Link{
			NATS: natsjstest.ConnectSilent(t).NATS,
		},
	}
}

func TestVerifyGivesUpOnASilentServerExactlyAtItsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := silentConn(t)
		began := time.Now()

		_, err := Verify(t.Context(), conn, rightstest.Topology())

		elapsed := time.Since(began)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Verify = %v, want %v", err, context.DeadlineExceeded)
		}
		difftest.Assert(t, "time spent on a silent server", 2*time.Second, elapsed)
	})
}
