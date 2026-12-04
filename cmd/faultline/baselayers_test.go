package main

import (
	"log/slog"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

type noopTracer struct{}

func (noopTracer) TracerProvider() trace.TracerProvider {
	return noop.NewTracerProvider()
}

func healthRoutes(trace.TracerProvider) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc(healthPath, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})
	return mux, nil
}

func TestTheRealLayersStopWithoutALateExit(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T, life *rolestack.Lifecycle, logs *logtest.Buffer) *rolestack.Stack
	}{
		{
			name: "tracing, http and stats",
			args: baseStack,
		},
		{
			name: "the ingester on NATS",
			args: func(t *testing.T, life *rolestack.Lifecycle, logs *logtest.Buffer) *rolestack.Stack {
				cluster := startNATS(t, singleNATSNode)
				ensureStreams(t, cluster.URLs()...)
				grantTestToken(t, defaultTenant, cluster.URLs()...)
				setup, _, _ := ingesterOn(t, cluster.URLs())
				return stackOf(t)(ingesterStack(setup, life, logtest.Logger(logs)))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
			life := rolestack.NewLifecycle(logtest.Logger(logs))
			stack := rolestacktest.With(tt.args(t, life, logs), life, logtest.Logger(logs))
			done := rolestacktest.Start(t, stack, notify.Context)
			waittest.Eventually(t, "serving", life.Served)
			notify.Send()
			rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
			logtest.AssertNoLine(t, logs, rolestack.EventComponentExit)
			logtest.AssertNoLine(t, logs, rolestack.EventForcedStop)
			logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
		})
	}
}

func baseStack(_ *testing.T, life *rolestack.Lifecycle, logs *logtest.Buffer) *rolestack.Stack {
	logger := logtest.Logger(logs)
	cfg := &Config{
		APIAddr: porttest.Loopback,
	}
	role := rolestacktest.With(&rolestack.Stack{}, life, logger)
	tracing, traced := selfTracing(cfg, logger)
	role.Layers = []rolestack.Layer{
		tracing,
		apiLayer(cfg.APIAddr, traced, logger),
		role.StatsLayer(),
	}
	return role
}

func TestARealLayerKeepsASignalDuringItsStart(t *testing.T) {
	tests := []struct {
		Name string
		Args func(cfg *Config, logs *logtest.Buffer) rolestack.Layer
	}{
		{
			Name: "tracing",
			Args: func(cfg *Config, logs *logtest.Buffer) rolestack.Layer {
				tracing, _ := selfTracing(cfg, logtest.Logger(logs))
				return tracing
			},
		},
		{
			Name: "http",
			Args: func(cfg *Config, logs *logtest.Buffer) rolestack.Layer {
				return apiLayer(cfg.APIAddr, noopTracer{}, logtest.Logger(logs))
			},
		},
		{
			Name: "stats",
			Args: func(_ *Config, logs *logtest.Buffer) rolestack.Layer {
				return rolestacktest.With(
					&rolestack.Stack{},
					rolestack.NewLifecycle(logtest.Logger(logs)),
					logtest.Logger(logs),
				).StatsLayer()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
			notify.Send()
			role := &rolestack.Stack{
				Layers: []rolestack.Layer{
					tt.Args(&Config{
						APIAddr: porttest.Loopback,
					}, logs),
				},
			}

			code := <-rolestacktest.Launch(t, role, notify.Context, logs)

			rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
			logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
		})
	}
}

func apiLayer(address string, tracer apiunit.TracerSource, logger *slog.Logger) rolestack.Layer {
	return apiunit.Layer(&apiunit.Config{
		Address: address,
		Tracer:  tracer,
		Logger:  logger,
	}, healthRoutes)
}
