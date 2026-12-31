package rolestack_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	otlpAddress = "127.0.0.1:41001"
	apiAddress  = "127.0.0.1:41002"
)

var errLineLost = errors.New("no space left on device")

func listensOn(component, address string) func() []rolestack.Listening {
	return func() []rolestack.Listening {
		return []rolestack.Listening{{
			Component: component,
			Address:   address,
		}}
	}
}

func listeningPair(second *rolestacktest.Layer) *rolestack.Stack {
	role := rolestacktest.Stack(&logtest.EventLog{},
		&rolestacktest.Layer{
			Name: "ingest",
		},
		second,
	)
	role.Layers[0].Listening = listensOn("otlp", otlpAddress)
	role.Layers[1].Listening = listensOn("api", apiAddress)
	return role
}

func TestTheListeningLineFollowsOnlyAStartThatReturnedNil(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		role := listeningPair(&rolestacktest.Layer{
			Name:     "http",
			StartErr: rolestack.ErrB,
		})
		code := <-rolestacktest.Launch(t, role, signaltest.NewNotify().Context, logs)
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
		difftest.Assert(t, "listening lines", []map[string]any{{
			"layer":     "ingest",
			"component": "otlp",
			"address":   otlpAddress,
		}},
			logtest.Picked(logs.All(t, "lifecycle.listening"), "layer", "component", "address"))
		difftest.Assert(t, "stop lines", []string{"layer_stopped http", "layer_stopped ingest"},
			rolestacktest.StopLines(t, logs))
	})
}

func TestTheListeningLinePrecedesTheServingState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		var beforeTheSecond []string
		role := listeningPair(&rolestacktest.Layer{
			Name: "http",
			OnStart: func() {
				beforeTheSecond = logtest.Messages(logs.Records(t))
			},
		})
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitOK, logs)
		difftest.Assert(t, "lines before the second layer starts",
			[]string{"lifecycle.state", "lifecycle.listening"}, beforeTheSecond)
		difftest.Assert(t, "lines until serving", []map[string]any{
			{
				"msg":   "lifecycle.state",
				"state": "starting",
			},
			{
				"msg":       "lifecycle.listening",
				"component": "otlp",
			},
			{
				"msg":       "lifecycle.listening",
				"component": "api",
			},
			{
				"msg":   "lifecycle.state",
				"state": "serving",
			},
		},
			logtest.Picked(logs.Records(t)[:4], "msg", "state", "component"))
	})
}

func TestTheListeningLineShowsAtEveryLogLevel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{
			Level: slog.LevelError,
		}))
		role := rolestacktest.With(listeningPair(&rolestacktest.Layer{
			Name: "http",
		}), rolestack.NewLifecycle(logger), logger)
		role.Clock = clocktest.Fixed{
			At: time.Date(2026, time.December, 20, 10, 30, 0, 0, time.UTC),
		}
		done := rolestacktest.Start(t, role, notify.Context)
		synctest.Wait()
		notify.Send()
		difftest.Assert(t, "exit code", rolestack.ExitOK, <-done)
		difftest.Assert(t, "lines at the error level", []map[string]any{
			{
				"time":      "2026-12-20T10:30:00Z",
				"level":     logtest.LevelInfo,
				"msg":       "lifecycle.listening",
				"layer":     "ingest",
				"component": "otlp",
				"address":   otlpAddress,
			},
			{
				"time":      "2026-12-20T10:30:00Z",
				"level":     logtest.LevelInfo,
				"msg":       "lifecycle.listening",
				"layer":     "http",
				"component": "api",
				"address":   apiAddress,
			},
		},
			logs.Records(t))
	})
}

type fullDiskHandler struct {
	slog.Handler
}

func (h fullDiskHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "lifecycle.listening" && record.Level == slog.LevelInfo {
		return errLineLost
	}
	return h.Handler.Handle(ctx, record)
}

func TestALostListeningLineIsReportedAndTheStackServes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		logger := slog.New(fullDiskHandler{
			Handler: logtest.Logger(logs).Handler(),
		})
		role := rolestacktest.Stack(&logtest.EventLog{},
			&rolestacktest.Layer{
				Name: "http",
			},
		)
		role.Layers[0].Listening = listensOn("api", apiAddress)
		done := rolestacktest.Start(t, rolestacktest.With(role, rolestack.NewLifecycle(logger), logger), notify.Context)
		synctest.Wait()
		notify.Send()
		rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
		difftest.Assert(t, "listening lines", []map[string]any{{
			"level": logtest.LevelWarn,
			"error": "no space left on device",
		}},
			logtest.Picked(logs.All(t, "lifecycle.listening"), "level", "error", "address"))
	})
}
