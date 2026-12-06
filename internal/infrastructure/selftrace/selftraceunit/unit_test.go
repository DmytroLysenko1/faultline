package selftraceunit_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit/selftraceunittest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
)

const (
	traceFlush      = 200 * time.Millisecond
	stageStart      = "tracing/start"
	brokenEndpoint  = "%zz"
	enabledEndpoint = "collector:4317"
)

var errFlush = errors.New("flush failed")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type flushTracing struct {
	hang bool
	err  error
}

func (f flushTracing) TracerProvider() trace.TracerProvider {
	return noop.NewTracerProvider()
}

func (f flushTracing) Shutdown(ctx context.Context) error {
	if f.hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.err
}

type ownTracing struct {
	provider trace.TracerProvider
}

func (o ownTracing) TracerProvider() trace.TracerProvider {
	return o.provider
}

func (o ownTracing) Shutdown(context.Context) error {
	return nil
}

func TestABrokenTracingEndpointFailsItsStage(t *testing.T) {
	current, _ := selftraceunit.Layer(selftraceunit.Config{
		Endpoint: brokenEndpoint,
		Logger:   logtest.Logger(&logtest.Buffer{}),
	})
	err := current.Unit.Start(t.Context(), nil)
	failure, found := errors.AsType[*rolestack.StageError](err)
	if !found || failure.Stage != stageStart {
		t.Fatalf("Start = %v, want the %s stage", err, stageStart)
	}
	if err := current.Unit.Stop(t.Context()); err != nil {
		t.Errorf("Stop of a tracing layer that never started = %v, want nil", err)
	}
}

func TestATracingFlushFailureIsAWarning(t *testing.T) {
	logs := &logtest.Buffer{}
	_, traced := selftraceunit.Layer(selftraceunit.Config{
		Logger: logtest.Logger(logs),
	})
	traced.Open = selftraceunittest.Opened(flushTracing{
		err: errFlush,
	})
	if err := traced.Start(t.Context(), nil); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
	if err := traced.Stop(t.Context()); err != nil {
		t.Fatalf("Stop = %v, want nil", err)
	}
	want := []map[string]any{
		{
			"level": logtest.LevelWarn,
			"layer": selftraceunit.LayerName,
			"error": errFlush.Error(),
		},
	}
	difftest.Assert(t, "forced_stop lines", want,
		logtest.Picked(logs.All(t, rolestack.EventForcedStop), "level", "layer", "error"))
}

func TestAFailedTracingFlushIsCodeZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		current, traced := selftraceunit.Layer(selftraceunit.Config{
			Logger: logtest.Logger(logs),
		})
		traced.Open = selftraceunittest.Opened(flushTracing{
			hang: true,
		})
		role := &rolestack.Stack{
			Layers: []rolestack.Layer{current},
		}
		rolestacktest.AssertCode(t, rolestacktest.SignalServed(t, role, logs), rolestack.ExitOK, logs)
		want := []map[string]any{
			{
				"level": logtest.LevelWarn,
				"layer": selftraceunit.LayerName,
			},
		}
		difftest.Assert(t, "forced_stop lines", want, logtest.Picked(logs.All(t, rolestack.EventForcedStop), "level", "layer"))
		logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
		logtest.AssertNoLine(t, logs, rolestack.EventStopFailed)
	})
}

func TestTheTracingLayerFlushesWithinTraceFlush(t *testing.T) {
	current, _ := selftraceunit.Layer(selftraceunit.Config{})
	difftest.Assert(t, "tracing stop budget", traceFlush, current.StopBudget)
}

func TestTheTracingContributionFollowsTheEndpoint(t *testing.T) {
	tests := []struct {
		Name string
		Args string
		Want int64
	}{
		{
			Name: "disabled",
		},
		{
			Name: "enabled",
			Args: enabledEndpoint,
			Want: selftrace.WorstHeapBytes(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			current, _ := selftraceunit.Layer(selftraceunit.Config{
				Endpoint: tt.Args,
			})
			difftest.Assert(t, "self-tracing contribution", tt.Want, membudget.Total(current.Contributions()))
		})
	}
}

func TestTheTracerProviderIsTheOneOpenedAtStart(t *testing.T) {
	own := sdktrace.NewTracerProvider()
	_, traced := selftraceunit.Layer(selftraceunit.Config{
		Endpoint: enabledEndpoint,
		Logger:   logtest.Logger(&logtest.Buffer{}),
	})
	traced.Open = selftraceunittest.Opened(ownTracing{
		provider: own,
	})
	if err := traced.Start(t.Context(), nil); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
	difftest.Assert(t, "provider after Start", true, traced.TracerProvider() == trace.TracerProvider(own))
}

func TestTheTracerProviderBeforeStartPanics(t *testing.T) {
	_, traced := selftraceunit.Layer(selftraceunit.Config{
		Endpoint: enabledEndpoint,
		Logger:   logtest.Logger(&logtest.Buffer{}),
	})
	defer func() {
		if recover() == nil {
			t.Errorf("TracerProvider before Start returned, want a panic")
		}
	}()
	traced.TracerProvider()
}

func TestTheTracingLayerKeepsASignalDuringItsStart(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	notify.Send()
	tracing, _ := selftraceunit.Layer(selftraceunit.Config{
		Logger: logtest.Logger(logs),
	})
	role := &rolestack.Stack{
		Layers: []rolestack.Layer{tracing},
	}

	code := <-rolestacktest.Launch(t, role, notify.Context, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}
