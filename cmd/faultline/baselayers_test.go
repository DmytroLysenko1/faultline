package main

import (
	"log/slog"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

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
				setup := ingesterOn(t, cluster.URLs())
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

func baseStack(t *testing.T, life *rolestack.Lifecycle, logs *logtest.Buffer) *rolestack.Stack {
	logger := logtest.Logger(logs)
	cfg := &Config{
		APIAddr: porttest.LoopbackAddress(),
	}
	role := rolestacktest.With(&rolestack.Stack{}, life, logger)
	tracing, traced, err := selfTracing(cfg, logger)
	if err != nil {
		t.Fatalf("selfTracing = %v", err)
	}
	api, err := apiLayer(cfg.APIAddr, traced, logger)
	if err != nil {
		t.Fatalf("apiLayer = %v", err)
	}
	role.Layers = []rolestack.Layer{
		tracing,
		api,
		role.StatsLayer(),
	}
	return role
}

func apiLayer(address netaddr.ListenAddress, tracer *selftraceunit.Unit, logger *slog.Logger) (rolestack.Layer, error) {
	return apiunit.Layer(&apiunit.Config{
		Address: address,
		Tracer:  tracer,
		Logger:  logger,
	}, apiunittest.HealthRoutes)
}
