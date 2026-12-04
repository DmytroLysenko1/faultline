package main

import (
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
)

const (
	attrServiceName = "service.name"
	callerSpan      = 1
	calleeSpan      = 2
	visibleDeadline = 20 * time.Second
	healthPath      = "/healthz"
)

func h2cClient(t *testing.T) *http.Client {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{
		Protocols: protocols,
	}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{
		Transport: transport,
	}
}

func callRequest(trace uint32) ptraceotlp.ExportRequest {
	traces := ptrace.NewTraces()
	appendSpan(traces, processingtest.Caller, ptrace.SpanKindClient, trace, callerSpan, 0)
	appendSpan(traces, processingtest.Callee, ptrace.SpanKindServer, trace, calleeSpan, callerSpan)
	return ptraceotlp.NewExportRequestFromTraces(traces)
}

func appendSpan(traces ptrace.Traces, service string, kind ptrace.SpanKind, trace uint32, spanID, parentID byte) {
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	resourceSpans.Resource().Attributes().PutStr(attrServiceName, service)
	created := resourceSpans.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	created.SetTraceID(pcommon.TraceID{
		byte(trace), byte(trace >> 8), byte(trace >> 16), 1,
	})
	created.SetSpanID(pcommon.SpanID{spanID})
	if parentID != 0 {
		created.SetParentSpanID(pcommon.SpanID{parentID})
	}
	created.SetKind(kind)
}

func calls(t *testing.T, graphs faultlinev1connect.GraphServiceClient) uint64 {
	t.Helper()
	response, err := graphs.GetGraph(t.Context(), connect.NewRequest(&faultlinev1.GetGraphRequest{}))
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	var total uint64
	for _, found := range response.Msg.GetGraph().GetEdges() {
		total += found.GetCalls()
	}
	return total
}
