package rolestack_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	waitPrefix                           = "nats."
	reasonNotReady                       = "streams_not_ready"
	reasonUnavailable                    = "jetstream_unavailable"
	streamHint        rolestack.WaitHint = "provision the streams first"
)

func TestAStreamWaitWarnsOncePerClassAndRemindsWithTheCurrentError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		life := rolestack.NewLifecycle(logtest.Logger(logs))
		waits := rolestack.WaitLog{
			State:  rolestack.StateWaitingStreams,
			Prefix: waitPrefix,
			Phases: life,
			Logger: logtest.Logger(logs),
			Clock:  clock.System{},
		}
		wait := rolestack.NewStreamWait(rolestack.NoHint)
		rounds := []struct {
			at     time.Duration
			reason string
			err    error
		}{
			{
				at:     0,
				reason: reasonNotReady,
				err:    rolestack.ErrA,
			},
			{
				at:     10 * time.Second,
				reason: reasonUnavailable,
				err:    rolestack.ErrB,
			},
			{
				at:     31 * time.Second,
				reason: reasonUnavailable,
				err:    rolestack.ErrC,
			},
			{
				at:     40 * time.Second,
				reason: reasonUnavailable,
				err:    rolestack.ErrB,
			},
			{
				at:     61 * time.Second,
				reason: reasonNotReady,
				err:    errors.Join(rolestack.ErrX, rolestack.ErrZ),
			},
		}
		began := time.Now()

		for _, round := range rounds {
			time.Sleep(time.Until(began.Add(round.at)))
			waits.Keep(t.Context(), wait, round.reason, round.err)
		}

		difftest.Assert(t, "one warning per class", []any{rolestack.ErrA.Error(), rolestack.ErrB.Error()}, append(
			logtest.Values(logs.All(t, waitPrefix+reasonNotReady), "error"),
			logtest.Values(logs.All(t, waitPrefix+reasonUnavailable), "error")...,
		))
		difftest.Assert(t, "the state is entered once", []string{"waiting_streams"}, rolestacktest.Timeline(t, logs))
		reminders := logs.All(t, rolestack.EventStillWaiting)
		got := [][]any{
			logtest.Values(reminders, "elapsed_seconds"),
			logtest.Values(reminders, "reason"),
			logtest.Values(reminders, "last_error"),
		}
		want := [][]any{
			{31.0, 61.0},
			{reasonUnavailable, reasonNotReady},
			{rolestack.ErrC.Error(), rolestack.ErrX.Error() + "; " + rolestack.ErrZ.Error()},
		}
		difftest.Assert(t, "reminders carry the current class and error on one line", want, got)
	})
}

func TestAStreamWaitWithAHintRemindsWithIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		waits := rolestack.WaitLog{
			State:  rolestack.StateWaitingStreams,
			Prefix: waitPrefix,
			Phases: rolestack.NewLifecycle(logtest.Logger(logs)),
			Logger: logtest.Logger(logs),
			Clock:  clock.System{},
		}
		wait := rolestack.NewStreamWait(streamHint)

		waits.Keep(t.Context(), wait, reasonNotReady, rolestack.ErrA)
		time.Sleep(rolestack.WaitReportPeriod + time.Second)
		waits.Keep(t.Context(), wait, reasonNotReady, rolestack.ErrA)

		reminders := logs.All(t, rolestack.EventStillWaiting)
		difftest.Assert(t, "reminder hints", []any{string(streamHint)}, logtest.Values(reminders, "hint"))
	})
}
