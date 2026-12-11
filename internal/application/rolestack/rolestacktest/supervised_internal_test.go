package rolestacktest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const waitBudget = time.Second

var errRefresh = errors.New("refresh failed")

type supervisedWait struct {
	Exited  bool
	Refresh bool
}

func waitOnce(t *testing.T, supervised *Supervised, name string) supervisedWait {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), waitBudget)
	defer cancel()
	exited, err := supervised.Wait(ctx, name)
	return supervisedWait{
		Exited:  exited,
		Refresh: errors.Is(err, errRefresh),
	}
}

func TestASpawnedRunIsAwaitedUntilItExitsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		supervised := Idle()
		ctx, cancel := context.WithCancel(t.Context())
		supervised.Spawn("refresh", func() error {
			<-ctx.Done()
			return errRefresh
		})
		running := waitOnce(t, supervised, "refresh")

		cancel()

		difftest.Assert(t, "running, then exited with its error", []any{
			supervisedWait{},
			supervisedWait{
				Exited:  true,
				Refresh: true,
			},
			supervisedWait{
				Exited: true,
			},
		}, []any{
			running,
			waitOnce(t, supervised, "refresh"),
			waitOnce(t, supervised, "never spawned"),
		})
	})
}

func TestTwoRunsUnderOneNameKeepBothExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		supervised := Idle()
		ctx, cancel := context.WithCancel(t.Context())
		supervised.Spawn("refresh", func() error {
			return errRefresh
		})
		supervised.Spawn("refresh", func() error {
			<-ctx.Done()
			return nil
		})
		running := waitOnce(t, supervised, "refresh")

		cancel()

		difftest.Assert(t, "running while the second runs, then the first exit kept", []any{
			supervisedWait{},
			supervisedWait{
				Exited:  true,
				Refresh: true,
			},
		}, []any{
			running,
			waitOnce(t, supervised, "refresh"),
		})
	})
}

func TestAScriptedWaitStillJoinsTheSpawnedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		supervised := Returns(true, nil)
		ctx, cancel := context.WithCancel(t.Context())
		var finished atomic.Bool
		supervised.Spawn("refresh", func() error {
			<-ctx.Done()
			finished.Store(true)
			return errRefresh
		})
		running := waitOnce(t, supervised, "refresh")

		cancel()

		difftest.Assert(t, "scripted answers, the run joined before the last", []any{
			supervisedWait{
				Exited: true,
			},
			supervisedWait{
				Exited: true,
			},
			true,
		}, []any{
			running,
			waitOnce(t, supervised, "refresh"),
			finished.Load(),
		})
	})
}
