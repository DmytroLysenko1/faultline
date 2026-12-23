//go:build !race

package connectapi_test

import (
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphmap"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const (
	probeNodes         = 10_000
	probeEdges         = 50_000
	probeRequests      = 3
	jsonContentType    = "application/json"
	emptyJSONRequest   = "{}"
	printableFirst     = '!'
	printableLast      = '~'
	randomSeed         = 7
	encodingGzip       = "gzip"
	encodingIdentity   = "identity"
	headerContentType  = "Content-Type"
	headerAccept       = "Accept-Encoding"
	randomSuffixDigits = 7
	mebibyte           = 1 << 20
)

type serviceNaming func(index int) resource.ServiceRef

func randomServices() serviceNaming {
	source := rand.New(rand.NewPCG(randomSeed, randomSeed))
	random := func(length int) string {
		var text strings.Builder
		for range length {
			text.WriteRune(printableFirst + rune(source.IntN(printableLast-printableFirst+1)))
		}
		return text.String()
	}
	return func(index int) resource.ServiceRef {
		suffix := fmt.Sprintf("%0*d", randomSuffixDigits, index)
		return resource.ServiceRef{
			Namespace: random(resource.MaxServiceNamespaceBytes),
			Name:      random(resource.MaxServiceNameBytes-randomSuffixDigits) + suffix,
		}
	}
}

func snapshotOf(naming serviceNaming) *topology.Snapshot {
	nodes := make([]topology.NodeView, 0, probeNodes)
	for index := range probeNodes {
		node := graph.NewNode(naming(index))
		node.UnansweredCalls = math.MaxUint64
		node.UnansweredFailedCalls = math.MaxUint64
		nodes = append(nodes, topology.NodeView{Node: node})
	}
	edges := make([]topology.EdgeView, 0, probeEdges)
	for index := range probeEdges {
		source := index % probeNodes
		target := (source + 1 + index/probeNodes) % probeNodes
		edges = append(edges, topology.EdgeView{Edge: graph.Edge{
			Source:      nodes[source].ID,
			Target:      nodes[target].ID,
			Calls:       math.MaxUint64,
			FailedCalls: math.MaxUint64,
		}})
	}
	return topologytest.WithWorstRED(&topology.Snapshot{
		Revision: math.MaxUint64,
		Nodes:    nodes,
		Edges:    edges,
	})
}

func serverPeak(t *testing.T, snapshot *topology.Snapshot, encoding string) int64 {
	t.Helper()
	server := startGraphServer(t, &staticReader{
		Snapshot: snapshot,
	}, defaultOptions())
	var worst int64
	for range probeRequests {
		before := heaptest.SettledLive()
		sampler := heaptest.StartPeakSampler(t)
		discardResponse(t, server.URL, server.Client(), encoding)
		worst = max(worst, sampler.Stop()-before)
	}
	runtime.KeepAlive(snapshot)
	return worst
}

func discardResponse(t *testing.T, address string, client *http.Client, encoding string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		address+faultlinev1connect.GraphServiceGetGraphProcedure, strings.NewReader(emptyJSONRequest))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	request.Header.Set(headerContentType, jsonContentType)
	request.Header.Set(headerAccept, encoding)
	response, err := client.Transport.RoundTrip(request)
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			t.Errorf("close response: %v", err)
		}
	}()
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatalf("read response: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GetGraph status %d", response.StatusCode)
	}
}

func TestWorstCaseHeapCoversOneGetGraphOnTheRealHandler(t *testing.T) {
	type args struct {
		naming   serviceNaming
		encoding string
	}
	model := graphservice.ResponseWeight(probeNodes, probeEdges)
	tests := []struct {
		Name string
		Args args
	}{
		{
			Name: "longest json, gzip",
			Args: args{
				naming:   telemetrytest.WorstService,
				encoding: encodingGzip,
			},
		},
		{
			Name: "longest json, identity",
			Args: args{
				naming:   telemetrytest.WorstService,
				encoding: encodingIdentity,
			},
		},
		{
			Name: "incompressible strings, gzip",
			Args: args{
				naming:   randomServices(),
				encoding: encodingGzip,
			},
		},
		{
			Name: "incompressible strings, identity",
			Args: args{
				naming:   randomServices(),
				encoding: encodingIdentity,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			snapshot := snapshotOf(tt.Args.naming)
			treeAndJSON := treeAndJSONBytes(t, snapshot)
			peak := serverPeak(t, snapshot, tt.Args.encoding)
			t.Logf("server held %.1f MiB, model %.1f MiB", float64(peak)/mebibyte, float64(model)/mebibyte)
			if peak > model {
				t.Errorf("server held %d bytes for one GetGraph, model %d", peak, model)
			}
			if peak < treeAndJSON {
				t.Errorf("server held %d bytes, less than its tree and JSON %d: the probe missed memory", peak, treeAndJSON)
			}
		})
	}
}

func responseTree(t *testing.T, snapshot *topology.Snapshot) *faultlinev1.GetGraphResponse {
	t.Helper()
	mapped, err := graphmap.Graph(snapshot)
	if err != nil {
		t.Fatalf("Graph: %v", err)
	}
	return &faultlinev1.GetGraphResponse{
		Graph: mapped,
	}
}

func treeBytes(t *testing.T, snapshot *topology.Snapshot) uint64 {
	t.Helper()
	return telemetrytest.HeapGrowth(func() any {
		return responseTree(t, snapshot)
	})
}

func TestResponseTreeModelCoversTheWorstMapping(t *testing.T) {
	snapshot := snapshotOf(randomServices())
	grown := treeBytes(t, snapshot)
	runtime.KeepAlive(snapshot)
	if model := graphservice.ResponseTreeBytes(probeNodes, probeEdges); int64(grown) > model {
		t.Errorf("the worst response tree took %d bytes, model %d", grown, model)
	}
}

const slowReaderWindow = time.Second

func treeAndJSONBytes(t *testing.T, snapshot *topology.Snapshot) int64 {
	t.Helper()
	encoded, err := protojson.Marshal(responseTree(t, snapshot))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return int64(treeBytes(t, snapshot)) + int64(len(encoded))
}

func TestASlowReaderHoldsOnlyTheWrittenWeight(t *testing.T) {
	snapshot := snapshotOf(randomServices())
	written := graphservice.WrittenWeight(probeNodes, probeEdges)
	treeAndJSON := treeAndJSONBytes(t, snapshot)
	tests := []struct {
		Name string
		Args string
		Want int64
	}{
		{Name: "identity", Args: encodingIdentity, Want: written},
		{Name: "gzip", Args: encodingGzip, Want: written + graphservice.ResponseBytes(probeNodes, probeEdges)},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			server := startGraphServer(t, &staticReader{Snapshot: snapshot}, defaultOptions())
			before := heaptest.SettledLive()
			defer debug.SetGCPercent(debug.SetGCPercent(-1))
			response := openWithoutReading(t, server.URL, server.Client(), tt.Args)
			sampler := heaptest.StartPeakSampler(t)
			time.Sleep(slowReaderWindow)
			held := sampler.Stop() - before
			if err := response.Body.Close(); err != nil {
				t.Errorf("close response: %v", err)
			}
			t.Logf("slow reader held %.1f MiB, model %.1f MiB", float64(held)/mebibyte, float64(tt.Want)/mebibyte)
			if held > tt.Want {
				t.Errorf("a slow reader held %d bytes, written weight %d", held, tt.Want)
			}
			if held < treeAndJSON {
				t.Errorf("a slow reader held %d bytes, less than its tree and JSON %d: the probe missed memory", held, treeAndJSON)
			}
		})
	}
	runtime.KeepAlive(snapshot)
}

func openWithoutReading(t *testing.T, address string, client *http.Client, encoding string) *http.Response {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		address+faultlinev1connect.GraphServiceGetGraphProcedure, strings.NewReader(emptyJSONRequest))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	request.Header.Set(headerContentType, jsonContentType)
	request.Header.Set(headerAccept, encoding)
	response, err := client.Transport.RoundTrip(request)
	if err != nil {
		t.Fatalf("GetGraph: %v", err)
	}
	return response
}
