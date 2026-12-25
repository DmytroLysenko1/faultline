package natsjs

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	unansweredSubject = "spans.p0"
	poolGenerations   = 2
)

func silentLink(t *testing.T, role string) *Link {
	t.Helper()
	options := &settled{
		ConnOptions: ConnOptions{
			Clock: wallclock.System{},
		},
		logger: slog.New(slog.DiscardHandler),
	}
	link, closed := newLink(role, "")
	link.NATS = natsjstest.ConnectSilent(t, slices.Concat(
		baseOptions(options, role, urlConnectTimeout),
		handlers(options, link, closed),
	)...).NATS
	return link
}

func silentLinks(t *testing.T) *Conn {
	t.Helper()
	return &Conn{
		Publish: silentLink(t, rolePublish),
		Feed:    silentLink(t, roleFeed),
		Control: silentLink(t, roleControl),
	}
}

func dropPooledTimers() {
	for range poolGenerations {
		runtime.GC()
	}
}

func TestCloseWithAPublishInFlightEndsInsideItsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer dropPooledTimers()
		conn := silentLinks(t)
		published := make(chan error, 1)
		go func() {
			_, err := conn.Publish.NATS.RequestWithContext(t.Context(), unansweredSubject, nil)
			published <- err
		}()
		synctest.Wait()
		started := time.Now()

		err := conn.Close(t.Context())

		if took := time.Since(started); err != nil || took >= 500*time.Millisecond {
			t.Errorf("Close = %v after %s, want nil inside 500ms", err, took)
		}
		if publishErr := <-published; !errors.Is(publishErr, nats.ErrConnectionClosed) {
			t.Errorf("the publish in flight = %v, want it ended by the closed connection", publishErr)
		}
	})
}

func TestCloseGivesUpAtItsBudgetOnALinkThatNeverReportsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := silentLinks(t)
		conn.Publish.NATS.Close()
		conn.Control.Closed = make(chan struct{})
		started := time.Now()

		err := conn.Close(t.Context())

		took := time.Since(started)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want DeadlineExceeded", err)
		}
		difftest.Assert(t, "time Close waits for a link", 500*time.Millisecond, took)
	})
}
