package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

func decoded(t *testing.T, body []byte) ptrace.Traces {
	t.Helper()
	request := ptraceotlp.NewExportRequest()
	if err := request.UnmarshalProto(body); err != nil {
		t.Fatalf("UnmarshalProto: %v", err)
	}
	return request.Traces()
}

func traceIDs(traces ptrace.Traces) map[pcommon.TraceID]bool {
	found := map[pcommon.TraceID]bool{}
	eachSpan(traces, func(_ string, observed ptrace.Span) {
		found[observed.TraceID()] = true
	})
	return found
}

var recordedAt = time.Unix(1_700_000_000, 0)

type recordedSpan struct {
	service string
	trace   byte
	id      byte
	parent  byte
	kind    ptrace.SpanKind
	from    time.Duration
	to      time.Duration
}

func recording(spans []recordedSpan, now time.Time, namespace string) ptrace.Traces {
	traces := ptrace.NewTraces()
	for _, one := range spans {
		resourceSpans := traces.ResourceSpans().AppendEmpty()
		resourceSpans.Resource().Attributes().PutStr(serviceKey, one.service)
		resourceSpans.Resource().Attributes().PutStr(namespaceKey, namespace)
		added := resourceSpans.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		added.SetTraceID(pcommon.TraceID{one.trace, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
		added.SetSpanID(pcommon.SpanID{one.id})
		added.SetParentSpanID(pcommon.SpanID{one.parent})
		added.SetKind(one.kind)
		added.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(one.from)))
		added.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(one.to)))
	}
	return traces
}

func inJSON(t *testing.T, traces ptrace.Traces) []byte {
	t.Helper()
	var encoder ptrace.JSONMarshaler
	line, err := encoder.MarshalTraces(traces)
	if err != nil {
		t.Fatalf("MarshalTraces: %v", err)
	}
	return line
}

func recordedFile(t *testing.T, lines ...ptrace.Traces) string {
	t.Helper()
	var content []byte
	for _, traces := range lines {
		content = append(append(content, inJSON(t, traces)...), '\n')
	}
	return filetest.Write(t, "recorded.json.gz", otlptest.Gzip(t, content))
}

func TestOnlyCallsWithBothHalvesAreExpected(t *testing.T) {
	const (
		client   = ptrace.SpanKindClient
		server   = ptrace.SpanKindServer
		internal = ptrace.SpanKindInternal
	)
	kept := []recordedSpan{
		{"web", 1, 1, 0, client, -9 * time.Second, -5 * time.Second},
		{"web", 1, 9, 1, internal, -8 * time.Second, -6 * time.Second},
		{"cart", 1, 2, 1, server, -8 * time.Second, -6 * time.Second},
		{"cart", 1, 3, 1, server, -8 * time.Second, -6 * time.Second},
		{"web", 1, 4, 0, client, -7 * time.Second, -4 * time.Second},
		{"db", 1, 5, 4, server, -6 * time.Second, -5 * time.Second},
		{"db", 2, 6, 4, server, -2 * time.Second, -time.Second},
	}
	slow := []recordedSpan{
		{"slow", 3, 7, 0, client, -5*time.Second - 1, 0},
		{"slow", 3, 8, 7, server, -2 * time.Second, -time.Second},
	}
	path := recordedFile(t, recording(kept, recordedAt, ""), recording(slow, recordedAt, ""))
	templates, err := loadTemplates(path, 2)
	if err != nil {
		t.Fatalf("loadTemplates: %v", err)
	}
	wantCalls := map[edge]int{
		called("svc:load-001/web", "svc:load-001/cart", 0).edge: 1,
		called("svc:load-001/web", "svc:load-001/db", 0).edge:   1,
	}
	if diff := cmp.Diff(wantCalls, templates[1].Calls); diff != "" {
		t.Errorf("calls (-want +got):\n%s", diff)
	}
	if templates[1].Spans != 7 || templates[1].Observed != 6 {
		t.Errorf("spans %d, observed %d, want 7, 6", templates[1].Spans, templates[1].Observed)
	}
	now := time.Unix(1_800_000_000, 0)
	for index := range kept {
		ends := -4 * time.Second
		if kept[index].trace == 2 {
			ends = -time.Second
		}
		kept[index].from -= ends
		kept[index].to -= ends
	}
	want := string(inJSON(t, recording(kept, now, "load-001")))
	if got := string(inJSON(t, decoded(t, templates[1].stamp(nil, 0, now)))); got != want {
		t.Errorf("the request stamped with number 0:\n%s\nwant the recording moved to end now:\n%s", got, want)
	}
}

func TestAClientThatNamesADatabaseOrAQueueIsNoCaller(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
		want  int
	}{
		{"a database", "db.system.name", "postgresql", 0},
		{"a database by its old name", "db.system", "redis", 0},
		{"a queue", "messaging.system", "kafka", 0},
		{"a database without a name", "db.system", "", 1},
		{"another attribute", "server.address", "db", 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			traces := recording([]recordedSpan{
				{"web", 1, 1, 0, ptrace.SpanKindClient, 0, time.Second},
				{"db", 1, 2, 1, ptrace.SpanKindServer, 0, time.Second},
			}, recordedAt, "")
			client := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
			client.Attributes().PutStr(tc.key, tc.value)
			if calls := callsOf(traces, "shop"); len(calls) != tc.want {
				t.Errorf("calls = %v, want %d", calls, tc.want)
			}
		})
	}
}

func TestTheExpectedGraphOfTheRecordingIsTheOneTheServiceShows(t *testing.T) {
	golden, err := os.ReadFile("../../test/demo/otel-demo/replay.golden.json")
	if err != nil {
		t.Fatalf("read the graph the service gave for the recording: %v", err)
	}
	var shown struct {
		Edges   []expectedEdge `json:"edges"`
		Pairing struct {
			Observed int
		} `json:"pairing"`
	}
	if err := json.Unmarshal(golden, &shown); err != nil {
		t.Fatalf("decode the graph: %v", err)
	}
	want := map[edge]int{}
	for _, drawn := range shown.Edges {
		want[drawn.edge] = drawn.Calls
	}
	recorded := joined(otlptest.DemoLines(t))
	observed := 0
	eachSpan(recorded, func(_ string, span ptrace.Span) {
		observed += counted(span.Kind())
	})
	if observed != shown.Pairing.Observed {
		t.Errorf("%d spans take part in the pairing, the service counted %d", observed, shown.Pairing.Observed)
	}
	got := callsOf(recorded, "otel-demo")
	if diff := cmp.Diff(want, got); diff != "" || len(got) != 20 {
		t.Errorf("%d edges, want 20 (-the service +the generator):\n%s", len(got), diff)
	}
}

func TestARecordingThatCannotBeReadIsRefused(t *testing.T) {
	const noSpans = "without a single span"
	line := inJSON(t, recording([]recordedSpan{{"web", 1, 1, 0, ptrace.SpanKindClient, 0, time.Second}}, recordedAt, ""))
	whole := otlptest.Gzip(t, line)
	for name, content := range map[string][]byte{
		"not zipped":           line,
		"cut in the middle":    whole[:len(whole)-12],
		"not a line of traces": otlptest.Gzip(t, append(append(slices.Clone(line), '\n'), "[]"...)),
		"not a line of json":   otlptest.Gzip(t, []byte("spans")),
		noSpans:                otlptest.Gzip(t, []byte("{}")),
	} {
		t.Run(name, func(t *testing.T) {
			templates, err := loadTemplates(filetest.Write(t, "recorded.json.gz", content), 1)
			if empty := name == noSpans; err == nil || templates != nil || errors.Is(err, errEmptyRecording) != empty {
				t.Errorf("loadTemplates = %d templates, %v, want an error, of an empty recording: %t", len(templates), err, empty)
			}
		})
	}
	if _, err := loadTemplates("no-such-file", 1); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("loadTemplates of a missing file = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestAWireFormThatIsNotUnderstoodIsRefused(t *testing.T) {
	id := otlptest.Message(traceIDField, make([]byte, 16))
	start := protowire.AppendFixed64(protowire.AppendTag(nil, startField, protowire.Fixed64Type), 1)
	end := protowire.AppendFixed64(protowire.AppendTag(nil, endField, protowire.Fixed64Type), 1)
	inSpan := func(fields ...[]byte) []byte {
		return otlptest.Message(resourceSpansField, otlptest.Message(scopeSpansField, otlptest.Message(spansField, slices.Concat(fields...))))
	}
	tests := []struct {
		name string
		wire []byte
		want error
	}{
		{"a whole span", inSpan(id, start, end), nil},
		{"no trace id", inSpan(start, end), errWire},
		{"no start", inSpan(id, end), errWire},
		{"no end", inSpan(id, start), errWire},
		{"a tag that is cut", []byte{0x80}, errWire},
		{"a value that is cut", inSpan(id, start, end)[:20], errWire},
		{"a span that is cut inside", inSpan(id, start, end, []byte{0x80}), errWire},
		{"a scope that is cut inside", otlptest.Message(resourceSpansField, otlptest.Message(scopeSpansField, []byte{0x80})), errWire},
		{"a resource that is cut inside", otlptest.Message(resourceSpansField, []byte{0x80}), errWire},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			built := template{
				Wire: tc.wire,
			}
			if err := built.locate(nil); !errors.Is(err, tc.want) {
				t.Errorf("locate = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestAStampedRequestKeepsTheGraphAndGetsNewTracesThatEndNow(t *testing.T) {
	templates, err := loadTemplates(recordedPath, 2)
	if err != nil {
		t.Fatalf("loadTemplates: %v", err)
	}
	built := &templates[1]
	now := time.Unix(1_800_000_000, 0)
	first := decoded(t, built.stamp(nil, 1, now))
	second := decoded(t, built.stamp(nil, 2, now))
	seen := traceIDs(first)
	for id := range traceIDs(second) {
		if seen[id] {
			t.Errorf("trace %s is in both requests", id)
		}
	}
	calls := callsOf(first, "load-001")
	if len(calls) == 0 || len(calls) != len(built.Calls) {
		t.Fatalf("edges = %d, want %d and more than none", len(calls), len(built.Calls))
	}
	for named, count := range built.Calls {
		if calls[named] != count {
			t.Errorf("%v: %d calls, want %d", named, calls[named], count)
		}
	}
	for id, lasted := range extentsOf(first) {
		if !lasted.last.AsTime().Equal(now) {
			t.Errorf("trace %s ends at %s, want %s", id, lasted.last.AsTime(), now)
		}
	}
}

func TestARequestStampedAgainIsTheSame(t *testing.T) {
	templates, err := loadTemplates(recordedPath, 1)
	if err != nil {
		t.Fatalf("loadTemplates: %v", err)
	}
	now := time.Unix(1_800_000_000, 0)
	first := bytes.Clone(templates[0].stamp(nil, 1, now))
	if again := templates[0].stamp(nil, 1, now); !bytes.Equal(first, again) {
		t.Error("the same serial and time gave another body")
	}
}
