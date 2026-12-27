package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/writetest"
	"github.com/DmytroLysenko1/faultline/test/demo/reference"
)

const (
	recordedPath = "../../" + reference.RecordingPath
	testToken    = "the-token"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestWrongSettingsAreRefusedBeforeAnythingIsSent(t *testing.T) {
	tests := []struct {
		name  string
		token string
		args  []string
		want  error
	}{
		{
			name:  "unknown protocol",
			token: testToken,
			args:  []string{"-protocol", "udp"},
			want:  errProtocol,
		},
		{
			name:  "no graphs",
			token: testToken,
			args:  []string{"-graphs", "0"},
			want:  errCounts,
		},
		{
			name:  "no workers",
			token: testToken,
			args:  []string{"-workers", "0"},
			want:  errCounts,
		},
		{
			name:  "negative rate",
			token: testToken,
			args:  []string{"-rate", "-1"},
			want:  errCounts,
		},
		{
			name:  "negative warmup",
			token: testToken,
			args:  []string{"-warmup", "-1s"},
			want:  errCounts,
		},
		{
			name:  "warmup as long as the run",
			token: testToken,
			args:  []string{"-warmup", "1s", "-duration", "1s"},
			want:  errCounts,
		},
		{
			name:  "an address of another machine",
			token: testToken,
			args:  []string{"-address", "192.0.2.1:4317"},
			want:  errAddress,
		},
		{
			name:  "a host name for an address",
			token: testToken,
			args:  []string{"-address", "collector:4317"},
			want:  errAddress,
		},
		{
			name:  "an address without a port",
			token: testToken,
			args:  []string{"-address", "127.0.0.1"},
			want:  errAddress,
		},
		{
			name: "no token",
			want: errNoToken,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tokenEnv, tc.token)
			var stdout, stderr bytes.Buffer
			if code := run(t.Context(), tc.args, &stdout, &stderr); code != 2 {
				t.Errorf("exit = %d, want 2", code)
			}
			if got, want := stderr.String(), "loadgen: "+tc.want.Error()+"\n"; got != want {
				t.Errorf("stderr = %q, want %q", got, want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want nothing", stdout.String())
			}
		})
	}
}

func TestAMissingRecordingFailsTheRun(t *testing.T) {
	t.Setenv(tokenEnv, testToken)
	var stdout, stderr bytes.Buffer
	if code := run(t.Context(), []string{"-recorded", "no-such-file"}, &stdout, &stderr); code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if !strings.HasPrefix(stderr.String(), "loadgen: ") || stdout.Len() != 0 {
		t.Errorf("stderr = %q, stdout = %q, want one error and no result", stderr.String(), stdout.String())
	}
}

func TestAnUnknownFlagIsRefusedWithTheUsage(t *testing.T) {
	t.Setenv(tokenEnv, testToken)
	var stdout, stderr bytes.Buffer
	if code := run(t.Context(), []string{"-no-such-flag"}, &stdout, &stderr); code != 2 {
		t.Errorf("exit = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "Usage of loadgen:") {
		t.Errorf("stderr = %q, want the usage", stderr.String())
	}
}

func TestTheSettingsLeftOut(t *testing.T) {
	t.Setenv(tokenEnv, testToken)
	got, err := parseOptions(nil, io.Discard)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	want := options{
		Recorded: "test/demo/otel-demo/traces.otlp.json.gz",
		Protocol: "grpc",
		Address:  "127.0.0.1:4317",
		Token:    testToken,
		Gzip:     true,
		Graphs:   1,
		Workers:  4,
		Duration: 30 * time.Second,
	}
	if got != want {
		t.Errorf("options = %+v, want %+v", got, want)
	}
}

var errFull = errors.New("no space")

type runSeen struct {
	receiver
	result result
}

const shortRunLimit = 10 * time.Second

type receiver struct {
	ids    map[pcommon.TraceID]bool
	served int
}

func shortRun(t *testing.T, stdout io.Writer) (int, *receiver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), shortRunLimit)
	defer cancel()
	seen := &receiver{
		ids: map[pcommon.TraceID]bool{},
	}
	served := porttest.UnstartedServer(t, http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		export, err := exportOf(request)
		if err != nil {
			t.Errorf("read the request: %v", err)
			cancel()
			return
		}
		seen.served++
		maps.Copy(seen.ids, traceIDs(export.Traces()))
	}))
	served.Start()
	t.Setenv(tokenEnv, testToken)
	args := []string{
		"-recorded", recordedPath, "-protocol", protocolHTTP, "-address", strings.TrimPrefix(served.URL, "http://"),
		"-graphs", "2", "-workers", "1", "-rate", "8", "-duration", "500ms",
	}
	return run(ctx, args, stdout, io.Discard), seen
}

func exportOf(request *http.Request) (ptraceotlp.ExportRequest, error) {
	export := ptraceotlp.NewExportRequest()
	body, err := unzipped(request.Body, request.Header.Get("Content-Encoding"))
	if err != nil {
		return export, err
	}
	return export, export.UnmarshalProto(body)
}

func shortResult(t *testing.T) runSeen {
	t.Helper()
	var stdout bytes.Buffer
	code, received := shortRun(t, &stdout)
	if code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
	seen := runSeen{
		receiver: *received,
	}
	if err := json.Unmarshal(stdout.Bytes(), &seen.result); err != nil {
		t.Fatalf("result: %v", err)
	}
	return seen
}

func TestARunPrintsWhatWasAcceptedForEveryEdge(t *testing.T) {
	before := time.Now().UnixMilli()
	seen := shortResult(t)
	got := seen.result
	calls := 0
	for _, sent := range got.Edges {
		calls += sent.Calls
	}
	if got.Requests == 0 || got.Requests != seen.served || got.Observed != got.Requests*373 || calls != got.Matched {
		t.Errorf("requests %d, served %d, observed %d, matched %d, calls of the edges %d",
			got.Requests, seen.served, got.Observed, got.Matched, calls)
	}
	if got.SpansPerRequest != 440 {
		t.Errorf("spans per request %d, want 440", got.SpansPerRequest)
	}
	if got.StartedAtMs < before || got.MeasuredToMs != got.StartedAtMs+500 {
		t.Errorf("started at %d, measured to %d, want 500 ms after a start that is not before %d",
			got.StartedAtMs, got.MeasuredToMs, before)
	}
}

func TestTwoRunsShareNoTrace(t *testing.T) {
	first, second := shortResult(t).ids, shortResult(t).ids
	for id := range second {
		if first[id] {
			t.Fatalf("trace %s is in both runs", id)
		}
	}
	if len(first) == 0 || len(second) == 0 {
		t.Errorf("%d and %d traces, want more than none", len(first), len(second))
	}
}

func TestAStoppedRunGivesNoResult(t *testing.T) {
	t.Setenv(tokenEnv, testToken)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var stdout, stderr bytes.Buffer
	if code := run(ctx, []string{"-recorded", recordedPath}, &stdout, &stderr); code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if got, want := stderr.String(), "loadgen: context canceled\n"; got != want || stdout.Len() != 0 {
		t.Errorf("stderr = %q, stdout = %q, want %q and no result", got, stdout.String(), want)
	}
}

func TestAResultThatCannotBeWrittenFailsTheRun(t *testing.T) {
	if code, _ := shortRun(t, writetest.Failing(errFull)); code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if code := run(t.Context(), []string{"-graphs", "0"}, io.Discard, writetest.Failing(errFull)); code != 1 {
		t.Errorf("exit = %d with a stderr that takes nothing, want 1", code)
	}
}
