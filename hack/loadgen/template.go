package main

import (
	"bufio"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	longestTrace      = 5 * time.Second
	namespaceKey      = "k8s.namespace.name"
	serviceKey        = "service.name"
	namespaceFormat   = "load-%03d"
	idFormat          = "svc:%s/%s"
	renumberedIDBytes = 8
	serialSpread      = 0x9E3779B97F4A7C15

	resourceSpansField protowire.Number = 1
	scopeSpansField    protowire.Number = 2
	spansField         protowire.Number = 2
	traceIDField       protowire.Number = 1
	startField         protowire.Number = 7
	endField           protowire.Number = 8
)

var (
	errEmptyRecording = errors.New("the recording holds no spans")
	errWire           = errors.New("unexpected wire form of the encoded request")
)

type edge struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

type spot struct {
	traceID   int
	start     int
	end       int
	idPrefix  uint64
	startsAgo uint64
	endsAgo   uint64
}

type template struct {
	Wire     []byte
	Spans    int
	Observed int
	Calls    map[edge]int
	spots    []spot
}

func loadTemplates(path string, graphs int) ([]template, error) {
	recorded, err := readRecording(path)
	if err != nil {
		return nil, err
	}
	dropLongTraces(recorded)
	if recorded.SpanCount() == 0 {
		return nil, errEmptyRecording
	}
	templates := make([]template, graphs)
	for index := range templates {
		built, err := newTemplate(recorded, fmt.Sprintf(namespaceFormat, index))
		if err != nil {
			return nil, err
		}
		templates[index] = built
	}
	return templates, nil
}

func readRecording(path string) (traces ptrace.Traces, err error) {
	traces = ptrace.NewTraces()
	file, err := os.OpenInRoot(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return traces, err
	}
	defer func() {
		err = errors.Join(err, file.Close())
	}()
	unzipped, err := gzip.NewReader(file)
	if err != nil {
		return traces, fmt.Errorf("unzip %s: %w", path, err)
	}
	return traces, appendLines(traces, unzipped)
}

func appendLines(traces ptrace.Traces, lines io.Reader) error {
	scanner := bufio.NewScanner(lines)
	var decoder ptrace.JSONUnmarshaler
	for scanner.Scan() {
		line, err := decoder.UnmarshalTraces(scanner.Bytes())
		if err != nil {
			return fmt.Errorf("decode a recorded line: %w", err)
		}
		line.ResourceSpans().MoveAndAppendTo(traces.ResourceSpans())
	}
	return scanner.Err()
}

type extent struct {
	first pcommon.Timestamp
	last  pcommon.Timestamp
}

func (e extent) with(observed ptrace.Span) extent {
	if e.last == 0 {
		return extent{
			first: observed.StartTimestamp(),
			last:  observed.EndTimestamp(),
		}
	}
	return extent{
		first: min(e.first, observed.StartTimestamp()),
		last:  max(e.last, observed.EndTimestamp()),
	}
}

func extentsOf(traces ptrace.Traces) map[pcommon.TraceID]extent {
	extents := map[pcommon.TraceID]extent{}
	eachSpan(traces, func(_ string, observed ptrace.Span) {
		extents[observed.TraceID()] = extents[observed.TraceID()].with(observed)
	})
	return extents
}

func eachSpan(traces ptrace.Traces, visit func(service string, observed ptrace.Span)) {
	for _, resourceSpans := range traces.ResourceSpans().All() {
		service, _ := resourceSpans.Resource().Attributes().Get(serviceKey)
		eachResourceSpan(resourceSpans, func(observed ptrace.Span) {
			visit(service.AsString(), observed)
		})
	}
}

func eachResourceSpan(resourceSpans ptrace.ResourceSpans, visit func(observed ptrace.Span)) {
	for _, scopeSpans := range resourceSpans.ScopeSpans().All() {
		for _, observed := range scopeSpans.Spans().All() {
			visit(observed)
		}
	}
}

func dropLongTraces(traces ptrace.Traces) {
	extents := extentsOf(traces)
	for _, resourceSpans := range traces.ResourceSpans().All() {
		for _, scopeSpans := range resourceSpans.ScopeSpans().All() {
			scopeSpans.Spans().RemoveIf(func(observed ptrace.Span) bool {
				lasted := extents[observed.TraceID()]
				return lasted.last.AsTime().Sub(lasted.first.AsTime()) > longestTrace
			})
		}
	}
	traces.ResourceSpans().RemoveIf(func(resourceSpans ptrace.ResourceSpans) bool {
		resourceSpans.ScopeSpans().RemoveIf(func(scopeSpans ptrace.ScopeSpans) bool {
			return scopeSpans.Spans().Len() == 0
		})
		return resourceSpans.ScopeSpans().Len() == 0
	})
}

func newTemplate(recorded ptrace.Traces, namespace string) (template, error) {
	traces := ptrace.NewTraces()
	recorded.CopyTo(traces)
	for _, resourceSpans := range traces.ResourceSpans().All() {
		resourceSpans.Resource().Attributes().PutStr(namespaceKey, namespace)
	}
	wire, err := ptraceotlp.NewExportRequestFromTraces(traces).MarshalProto()
	if err != nil {
		return template{}, fmt.Errorf("encode the request: %w", err)
	}
	built := template{
		Wire:  wire,
		Spans: traces.SpanCount(),
		Calls: callsOf(traces, namespace),
	}
	eachSpan(traces, func(_ string, observed ptrace.Span) {
		built.Observed += counted(observed.Kind())
	})
	if err := built.locate(extentsOf(traces)); err != nil {
		return template{}, err
	}
	return built, nil
}

func counted(kind ptrace.SpanKind) int {
	if kind == ptrace.SpanKindClient || kind == ptrace.SpanKindServer {
		return 1
	}
	return 0
}

type spanKey struct {
	trace pcommon.TraceID
	span  pcommon.SpanID
}

func callsOf(traces ptrace.Traces, namespace string) map[edge]int {
	callers := map[spanKey]string{}
	eachSpan(traces, func(service string, observed ptrace.Span) {
		if observed.Kind() == ptrace.SpanKindClient {
			callers[spanKey{
				trace: observed.TraceID(),
				span:  observed.SpanID(),
			}] = service
		}
	})
	calls := map[edge]int{}
	eachSpan(traces, func(service string, observed ptrace.Span) {
		parent := spanKey{
			trace: observed.TraceID(),
			span:  observed.ParentSpanID(),
		}
		caller, found := callers[parent]
		if observed.Kind() != ptrace.SpanKindServer || !found {
			return
		}
		delete(callers, parent)
		calls[edge{
			Source: fmt.Sprintf(idFormat, namespace, caller),
			Target: fmt.Sprintf(idFormat, namespace, service),
		}]++
	})
	return calls
}

func (t *template) locate(extents map[pcommon.TraceID]extent) error {
	return eachField(t.Wire, 0, resourceSpansField, func(from, to int) error {
		return eachField(t.Wire[:to], from, scopeSpansField, func(from, to int) error {
			return eachField(t.Wire[:to], from, spansField, func(from, to int) error {
				found, err := spotOf(t.Wire[:to], from, extents)
				t.spots = append(t.spots, found)
				return err
			})
		})
	})
}

func spotOf(wire []byte, from int, extents map[pcommon.TraceID]extent) (spot, error) {
	var found spot
	err := errors.Join(
		eachField(wire, from, traceIDField, func(at, _ int) error {
			found.traceID = at
			return nil
		}),
		eachField(wire, from, startField, func(at, _ int) error {
			found.start = at
			return nil
		}),
		eachField(wire, from, endField, func(at, _ int) error {
			found.end = at
			return nil
		}),
	)
	if err != nil || found.traceID == 0 || found.start == 0 || found.end == 0 {
		return found, errors.Join(err, errWire)
	}
	last := uint64(extents[pcommon.TraceID(wire[found.traceID:found.traceID+len(pcommon.TraceID{})])].last)
	found.idPrefix = binary.BigEndian.Uint64(wire[found.traceID:])
	found.startsAgo = last - binary.LittleEndian.Uint64(wire[found.start:])
	found.endsAgo = last - binary.LittleEndian.Uint64(wire[found.end:])
	return found, nil
}

func eachField(wire []byte, from int, wanted protowire.Number, visit func(from, to int) error) error {
	for at := from; at < len(wire); {
		found, err := fieldAt(wire, at)
		if err != nil {
			return err
		}
		if err := found.offer(wanted, visit); err != nil {
			return err
		}
		at = found.to
	}
	return nil
}

type field struct {
	number protowire.Number
	from   int
	to     int
}

func (f field) offer(wanted protowire.Number, visit func(from, to int) error) error {
	if f.number != wanted {
		return nil
	}
	return visit(f.from, f.to)
}

func fieldAt(wire []byte, at int) (field, error) {
	number, kind, tagBytes := protowire.ConsumeTag(wire[at:])
	if tagBytes < 0 {
		return field{}, errWire
	}
	at += tagBytes
	valueBytes := protowire.ConsumeFieldValue(number, kind, wire[at:])
	if valueBytes < 0 {
		return field{}, errWire
	}
	found := field{
		number: number,
		from:   at,
		to:     at + valueBytes,
	}
	if kind == protowire.BytesType {
		_, prefix := protowire.ConsumeVarint(wire[at:])
		found.from += prefix
	}
	return found, nil
}

func (t *template) stamp(body []byte, serial uint64, now time.Time) []byte {
	body = append(body[:0], t.Wire...)
	ends := uint64(now.UnixNano())
	for index := range t.spots {
		at := &t.spots[index]
		binary.BigEndian.PutUint64(body[at.traceID:at.traceID+renumberedIDBytes], at.idPrefix^serial*serialSpread)
		binary.LittleEndian.PutUint64(body[at.start:], ends-at.startsAgo)
		binary.LittleEndian.PutUint64(body[at.end:], ends-at.endsAgo)
	}
	return body
}
