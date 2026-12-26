package connectapi_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
)

const (
	protoContentType  = "application/proto"
	jsonContentType   = "application/json"
	emptyJSONRequest  = "{}"
	encodingGzip      = "gzip"
	encodingIdentity  = "identity"
	headerContentType = "Content-Type"
	headerEncoding    = "Content-Encoding"
	headerAccept      = "Accept-Encoding"
	gzipFlagsByte     = 3
	reservedFlag      = 0x80
	meshServices      = 100
	callsPerService   = 5

	sizeToleranceShare = 100
)

type graphAsk struct {
	contentType string
	encoding    string
	accept      string
	body        []byte
}

func meshSnapshot(services int) *topology.Snapshot {
	mesh := &topology.Snapshot{
		Revision: 1,
	}
	for index := range services {
		mesh.Nodes = append(mesh.Nodes, topology.NodeView{
			Node: graph.NewNode(telemetrytest.Service("service-" + strconv.Itoa(index))),
		})
	}
	for index := range services * callsPerService {
		source := index % services
		mesh.Edges = append(mesh.Edges, topology.EdgeView{
			Source:      mesh.Nodes[source].ID,
			Target:      mesh.Nodes[(source+1+index/services)%services].ID,
			Calls:       uint64(index),
			FailedCalls: uint64(source),
		})
	}
	return mesh
}

func askGraph(tb testing.TB, handler http.Handler, asked graphAsk) *httptest.ResponseRecorder {
	tb.Helper()
	request := httptest.NewRequestWithContext(tb.Context(), http.MethodPost,
		faultlinev1connect.GraphServiceGetGraphProcedure, bytes.NewReader(asked.body))
	request.Header.Set(headerContentType, asked.contentType)
	request.Header.Set(headerAccept, asked.accept)
	if asked.encoding != "" {
		request.Header.Set(headerEncoding, asked.encoding)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		tb.Fatalf("GetGraph status %d: %s", recorder.Code, recorder.Body.String())
	}
	if diff := cmp.Diff(asked.accept, encodingOf(recorder.Header())); diff != "" {
		tb.Fatalf("encoding of the answer (-want +got):\n%s", diff)
	}
	return recorder
}

func encodingOf(header http.Header) string {
	if encoding := header.Get(headerEncoding); encoding != "" {
		return encoding
	}
	return encodingIdentity
}

func unzipped(t *testing.T, stream io.Reader) []byte {
	t.Helper()
	reader, err := gzip.NewReader(stream)
	if err != nil {
		t.Fatalf("open the answer: %v", err)
	}
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("unzip the answer: %v", err)
	}
	return content
}

func TestAZippedGraphAnswerHoldsThePlainAnswer(t *testing.T) {
	tests := []struct {
		name string
		args graphAsk
	}{
		{
			name: "json",
			args: graphAsk{
				contentType: jsonContentType,
				body:        []byte(emptyJSONRequest),
			},
		},
		{
			name: "proto",
			args: graphAsk{
				contentType: protoContentType,
			},
		},
	}
	graphs := &largeThenSmallReader{
		Large:      meshSnapshot(meshServices),
		LargeCalls: 2,
		Small:      smallSnapshot(),
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			graphs.Calls.Store(0)
			handler := newMux(t, graphs, defaultOptions())
			for _, size := range []string{"large", "small"} {
				plain := tt.args
				plain.accept = encodingIdentity
				zipped := tt.args
				zipped.accept = encodingGzip
				want := askGraph(t, handler, plain).Body.Bytes()
				got := unzipped(t, askGraph(t, handler, zipped).Body)
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("%s answer (-plain +unzipped):\n%s", size, diff)
				}
			}
		})
	}
}

func zippedByTheStandardLibrary(t *testing.T, content []byte) int {
	t.Helper()
	var zipped bytes.Buffer
	writer := gzip.NewWriter(&zipped)
	if _, err := writer.Write(content); err != nil {
		t.Fatalf("zip the answer: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close the zipped answer: %v", err)
	}
	return zipped.Len()
}

func TestAZippedGraphAnswerIsNoLargerThanFromTheStandardLibrary(t *testing.T) {
	tests := []struct {
		name string
		args graphAsk
	}{
		{
			name: "json",
			args: graphAsk{
				contentType: jsonContentType,
				accept:      encodingGzip,
				body:        []byte(emptyJSONRequest),
			},
		},
		{
			name: "proto",
			args: graphAsk{
				contentType: protoContentType,
				accept:      encodingGzip,
			},
		},
	}
	handler := newMux(t, &staticReader{
		Snapshot: meshSnapshot(meshServices),
	}, defaultOptions())
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			answer := askGraph(t, handler, tt.args).Body
			got := answer.Len()
			judge := zippedByTheStandardLibrary(t, unzipped(t, answer))
			if limit := judge + judge/sizeToleranceShare; got > limit {
				t.Errorf("zipped answer took %d bytes, the standard library %d", got, judge)
			}
		})
	}
}

func TestAZippedGraphRequestIsReadByTheStandardLibrary(t *testing.T) {
	var body bytes.Buffer
	writer := gzip.NewWriter(&body)
	if _, err := io.WriteString(writer, emptyJSONRequest); err != nil {
		t.Fatalf("zip the request: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close the zipped request: %v", err)
	}
	body.Bytes()[gzipFlagsByte] |= reservedFlag
	askGraph(t, newMux(t, &staticReader{
		Snapshot: smallSnapshot(),
	}, defaultOptions()), graphAsk{
		contentType: jsonContentType,
		encoding:    encodingGzip,
		accept:      encodingGzip,
		body:        body.Bytes(),
	})
}

func BenchmarkGetGraphZipped(b *testing.B) {
	tests := []struct {
		name string
		args graphAsk
	}{
		{
			name: "json",
			args: graphAsk{
				contentType: jsonContentType,
				accept:      encodingGzip,
				body:        []byte(emptyJSONRequest),
			},
		},
		{
			name: "proto",
			args: graphAsk{
				contentType: protoContentType,
				accept:      encodingGzip,
			},
		},
	}
	for _, tt := range tests {
		for _, services := range []int{meshServices, meshServices * callsPerService} {
			b.Run(tt.name+"/services="+strconv.Itoa(services), func(b *testing.B) {
				handler := newMux(b, &staticReader{
					Snapshot: meshSnapshot(services),
				}, defaultOptions())
				size := 0
				b.ReportAllocs()
				for b.Loop() {
					size = askGraph(b, handler, tt.args).Body.Len()
				}
				b.ReportMetric(float64(size), "zipped-B")
			})
		}
	}
}
