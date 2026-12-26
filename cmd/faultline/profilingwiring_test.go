package main

import (
	"net/http"
	"testing"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlpunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/profiling"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	pprofIndexPath   = "/debug/pprof/"
	pprofCmdlinePath = "/debug/pprof/cmdline"
	pprofLayer       = "pprof"
)

func TestAPprofAddressIsRefusedInOneLine(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "every interface",
			args: "0.0.0.0:6060",
			want: `PPROF_ADDR: "0.0.0.0:6060" is not a loopback IP literal, profiles are served inside the pod only`,
		},
		{
			name: "no port",
			args: "127.0.0.1",
			want: `PPROF_ADDR: invalid address "127.0.0.1" (address 127.0.0.1: missing port in address), want host:port`,
		},
		{
			name: "the port of the API",
			args: "127.0.0.1:8080",
			want: `PPROF_ADDR: "127.0.0.1:8080" shares port 8080 and must differ from API_ADDR ("127.0.0.1:8080")`,
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandProcessor, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				values := processorEnvironment(t, map[string]string{
					envPprofAddr: tt.args,
				})
				assertRefusedWithTheLine(t, command, values, tt.want)
			})
		}
	}
}

func TestAPprofAddressOnAnOTLPPortIsRefused(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "grpc",
			args: "127.0.0.1:4317",
			want: `PPROF_ADDR: "127.0.0.1:4317" shares port 4317 and must differ from OTLP_GRPC_ADDR ("127.0.0.1:4317")`,
		},
		{
			name: "http",
			args: "127.0.0.1:4318",
			want: `PPROF_ADDR: "127.0.0.1:4318" shares port 4318 and must differ from OTLP_HTTP_ADDR ("127.0.0.1:4318")`,
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				values := processorEnvironment(t, map[string]string{
					envPprofAddr: tt.args,
				})
				assertRefusedWithTheLine(t, command, values, tt.want)
			})
		}
	}
}

func layersAt(t *testing.T, command, address string) []string {
	t.Helper()
	proc := processOf(processorEnvironment(t, map[string]string{
		envPprofAddr: address,
	}))
	logger := logtest.Logger(&logtest.Buffer{})
	life := rolestack.NewLifecycle(logger)
	switch command {
	case commandIngester:
		setup, err := loadIngester(proc, clock.System{})
		if err != nil {
			t.Fatalf("loadIngester: %v", err)
		}
		return layerNames(stackOf(t)(ingesterStack(&setup, life, logger)))
	case commandProcessor:
		setup, err := loadProcessor(proc, clock.System{})
		if err != nil {
			t.Fatalf("loadProcessor: %v", err)
		}
		return layerNames(stackOf(t)(processorStack(&setup, life, logger)))
	default:
		setup, err := loadAll(proc, clock.System{})
		if err != nil {
			t.Fatalf("loadAll: %v", err)
		}
		return layerNames(stackOf(t)(allStack(&setup, life, logger)))
	}
}

func layerNames(role *rolestack.Stack) []string {
	return lo.Map(role.Layers, func(layer rolestack.Layer, _ int) string {
		return layer.Name
	})
}

func TestPprofIsTheFirstLayerOfEveryRoleAndAbsentWhenOff(t *testing.T) {
	tests := []struct {
		name string
		args string
		want []string
	}{
		{
			name: "ingester",
			args: commandIngester,
			want: []string{"tracing", "http", "conn", "stats", "directory", "journal", "otlp"},
		},
		{
			name: "processor",
			args: commandProcessor,
			want: []string{"tracing", "http", "conn", "stats", "p0"},
		},
		{
			name: "all",
			args: commandAll,
			want: []string{"tracing", "http", "conn", "stats", "directory", "journal", "otlp", "p0"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "layers when off", tt.want, layersAt(t, tt.args, ""))
			difftest.Assert(t, "layers when on", append([]string{pprofLayer}, tt.want...), layersAt(t, tt.args, porttest.Loopback))
		})
	}
}

type profileAnswers struct {
	Index   int
	Cmdline int
}

func TestOnlyThePprofPortOfAllAnswersProfiles(t *testing.T) {
	cluster := provisionedNATS(t)
	refused := profileAnswers{
		Index:   http.StatusNotFound,
		Cmdline: http.StatusNotFound,
	}
	tests := []struct {
		name string
		args string
		want map[string]profileAnswers
	}{
		{
			name: "off",
			want: map[string]profileAnswers{
				apiunit.Component:      refused,
				otlpunit.Component:     {},
				otlpunit.ComponentHTTP: refused,
			},
		},
		{
			name: "on",
			args: porttest.Loopback,
			want: map[string]profileAnswers{
				profiling.Component: {
					Index:   http.StatusOK,
					Cmdline: http.StatusNotFound,
				},
				apiunit.Component:      refused,
				otlpunit.Component:     {},
				otlpunit.ComponentHTTP: refused,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := allEnvironment(t, cluster.URLs())
			values[envPprofAddr] = tt.args
			run := startAll(t, values)

			got := map[string]profileAnswers{}
			for _, listening := range run.logs.All(t, rolestack.EventListening) {
				address := listening["address"].(string)
				got[listening["component"].(string)] = profileAnswers{
					Index:   statusOf(t, address, pprofIndexPath),
					Cmdline: statusOf(t, address, pprofCmdlinePath),
				}
			}

			difftest.Assert(t, "answers of every open port", tt.want, got)
			run.sig.Send()
			rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
		})
	}
}

func TestAllWithPprofOnStopsItLast(t *testing.T) {
	cluster := provisionedNATS(t)
	values := allEnvironment(t, cluster.URLs())
	values[envPprofAddr] = porttest.Loopback
	run := startAll(t, values)

	run.sig.Send()

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
	want := append(append([]any{}, allStopOrder...), pprofLayer)
	difftest.Assert(t, "stop order", want, logtest.Values(run.logs.All(t, rolestack.EventLayerStopped), "layer"))
	logtest.AssertErrors(t, run.logs)
}

func TestAForcedPprofStopReachesTheLogOfTheRole(t *testing.T) {
	logs := &logtest.Buffer{}
	layers, err := profilingLayers(&Config{
		PprofAddr: porttest.LoopbackAddress(),
	}, nil, logtest.Logger(logs))
	if err != nil {
		t.Fatalf("profilingLayers: %v", err)
	}
	running := rolestacktest.Run(t, logs, layers...)
	address := rolestacktest.ListeningAddress(t, logs.Records(t), profiling.Component)
	otlptest.DialRaw(t, address)
	difftest.Assert(t, "status after the silent connection was accepted", http.StatusOK, statusOf(t, address, pprofIndexPath))

	running.Stop()

	forced := logtest.Values(logs.All(t, rolestack.EventForcedStop), "layer")
	difftest.Assert(t, "forced layers", []any{pprofLayer}, forced)
}
