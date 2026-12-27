package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/writetest"
)

const (
	recordedPath = "../../" + defaultRecorded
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
	result result
	ids    map[pcommon.TraceID]bool
}

func shortRun(t *testing.T, stdout io.Writer) (int, map[pcommon.TraceID]bool) {
	t.Helper()
	ids := map[pcommon.TraceID]bool{}
	served := porttest.UnstartedServer(t, http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		body, err := unzipped(request.Body, request.Header.Get("Content-Encoding"))
		if err != nil {
			t.Errorf("read the request: %v", err)
		}
		maps.Copy(ids, traceIDs(decoded(t, body)))
	}))
	served.Start()
	t.Setenv(tokenEnv, testToken)
	args := []string{
		"-recorded", recordedPath, "-protocol", protocolHTTP, "-address", strings.TrimPrefix(served.URL, "http://"),
		"-graphs", "2", "-workers", "1", "-rate", "100", "-duration", "40ms",
	}
	return run(t.Context(), args, stdout, io.Discard), ids
}

func shortResult(t *testing.T) runSeen {
	t.Helper()
	var stdout bytes.Buffer
	code, ids := shortRun(t, &stdout)
	if code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
	seen := runSeen{
		ids: ids,
	}
	if err := json.Unmarshal(stdout.Bytes(), &seen.result); err != nil {
		t.Fatalf("result: %v", err)
	}
	return seen
}

func TestARunPrintsWhatWasAcceptedForEveryEdge(t *testing.T) {
	before := time.Now().UnixMilli()
	got := shortResult(t).result
	calls := 0
	for _, sent := range got.Edges {
		calls += sent.Calls
	}
	if got.Requests != 4 || got.Spans != 4*440 || got.Observed != 4*373 || calls != got.Matched || calls == 0 {
		t.Errorf("requests %d, spans %d, observed %d, matched %d, calls of the edges %d",
			got.Requests, got.Spans, got.Observed, got.Matched, calls)
	}
	if got.StartedAtMs < before || got.MeasuredToMs != got.StartedAtMs+40 {
		t.Errorf("started at %d, measured to %d, want 40 ms after a start that is not before %d",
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
	if len(first) == 0 || len(first) != len(second) {
		t.Errorf("%d and %d traces, want the same number and more than none", len(first), len(second))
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
