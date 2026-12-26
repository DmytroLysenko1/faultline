package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	tinyLimit      = "2GiB"
	tinyLimitBytes = 2 << 30
)

func startWith(t *testing.T, values map[string]string) (int, []map[string]any) {
	t.Helper()
	values[envMemoryLimit] = tinyLimit
	values[envNATSURL] = testNATSURL
	values[envCheckpointDir] = t.TempDir()
	var stderr bytes.Buffer
	limits := &recordedLimit{}
	current := &process{
		Args: []string{
			commandAll,
		},
		Lookup:         environment(withIdentity(t, values, rights.AllName)),
		ReadBuild:      noBuildRecord,
		ReadCgroup:     membudgettest.NoCgroup,
		SetMemoryLimit: limits.setLimit,
		Stderr:         &stderr,
		Hostname:       podHostname,
		Notify:         signaltest.NewNotify().Context,
	}
	assertTheHTTPLayerRefusesTheBusyPort(t, *current)
	code := realMain(current)
	if diff := cmp.Diff([]int64{tinyLimitBytes}, limits.set); diff != "" {
		t.Errorf("memory limit set (-want +got):\n%s", diff)
	}
	return code, jsonLines(t, stderr.String())
}

func assertTheHTTPLayerRefusesTheBusyPort(t *testing.T, current process) {
	t.Helper()
	current.SetMemoryLimit = (&recordedLimit{}).setLimit
	current.Stderr = io.Discard
	role, err := prepareRole(&current, allRole())
	if err != nil {
		t.Fatalf("prepareRole: %v", err)
	}
	api := role.Layers[slices.IndexFunc(role.Layers, func(candidate rolestack.Layer) bool {
		return candidate.Name == layerHTTP
	})]
	logs := &logtest.Buffer{}
	rolestacktest.Run(t, logs, api).Stop()
	if len(logs.All(t, rolestack.EventStartFailed)) == 0 {
		t.Fatalf("the http layer of all takes both ports, realMain would go on to dial NATS")
	}
}

func jsonLines(t *testing.T, output string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	scanner := bufio.NewScanner(strings.NewReader(output))
	for scanner.Scan() {
		line := map[string]any{}
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatalf("stderr line is not JSON: %v\n%s", err, scanner.Text())
		}
		lines = append(lines, line)
	}
	return lines
}

type startFailure struct {
	Code         int
	MemoryEvent  string
	MemorySource string
	FailureEvent string
	NamesAddress bool
}

func failureOf(lines []map[string]any, address string) startFailure {
	var got startFailure
	for _, line := range lines {
		switch line["msg"] {
		case rolestack.EventMemoryLimit:
			got.MemoryEvent = rolestack.EventMemoryLimit
			got.MemorySource, _ = line["source"].(string)
		case rolestack.EventStartFailed:
			got.FailureEvent = rolestack.EventStartFailed
			reason, _ := line["error"].(string)
			got.NamesAddress = strings.Contains(reason, address)
		}
	}
	return got
}

func TestBusyPortFailsWithItsAddress(t *testing.T) {
	want := startFailure{
		Code:         exitFailure,
		MemoryEvent:  rolestack.EventMemoryLimit,
		MemorySource: string(membudget.SourceEnv),
		FailureEvent: rolestack.EventStartFailed,
		NamesAddress: true,
	}
	tests := []struct {
		Name string
		Args func(t *testing.T) (map[string]string, string)
		Want startFailure
	}{
		{
			Name: "busy otlp port",
			Args: func(t *testing.T) (map[string]string, string) {
				busy := porttest.Listen(t).Addr().String()
				return map[string]string{
					envOTLPAddr:     busy,
					envOTLPHTTPAddr: porttest.Loopback,
					envAPIAddr:      porttest.Loopback,
				}, busy
			},
			Want: want,
		},
		{
			Name: "busy port with self-tracing leaves no exporter behind",
			Args: func(t *testing.T) (map[string]string, string) {
				busy := porttest.Listen(t).Addr().String()
				return map[string]string{
					envOTLPAddr:     busy,
					envOTLPHTTPAddr: porttest.Loopback,
					envAPIAddr:      porttest.Loopback,
					envSelfTracing:  porttest.Refused,
				}, busy
			},
			Want: want,
		},
		{
			Name: "busy otlp http port",
			Args: func(t *testing.T) (map[string]string, string) {
				busy := porttest.Listen(t).Addr().String()
				return map[string]string{
					envOTLPAddr:     porttest.Loopback,
					envOTLPHTTPAddr: busy,
					envAPIAddr:      porttest.Loopback,
				}, busy
			},
			Want: want,
		},
		{
			Name: "busy api port",
			Args: func(t *testing.T) (map[string]string, string) {
				busy := porttest.Listen(t).Addr().String()
				return map[string]string{
					envOTLPAddr:     porttest.Loopback,
					envOTLPHTTPAddr: porttest.Loopback,
					envAPIAddr:      busy,
				}, busy
			},
			Want: want,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			values, busy := tt.Args(t)
			code, lines := startWith(t, values)
			got := failureOf(lines, busy)
			got.Code = code
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("start (-want +got):\n%s", diff)
			}
		})
	}
}
