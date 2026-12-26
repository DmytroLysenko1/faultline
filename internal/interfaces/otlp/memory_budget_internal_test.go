package otlp

import (
	"bufio"
	"bytes"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const (
	longServerNameBytes  = 6_000
	distinctHeaders      = 480
	distinctNameBytes    = 17
	distinctValueBytes   = 11
	distinctTrailers     = 480
	unfinishedTailBytes  = 32_772
	lastRecordShareBytes = 2_000
	shortNameBytes       = 4
	shortValueBytes      = 1
)

func TestHTTPConnectionsHeapBytes(t *testing.T) {
	want := map[int]int64{
		DefaultAllMaxConnections: 3_792_992,
		DefaultMaxConnections:    60_687_872,
		MaxMaxConnections:        971_005_952,
	}
	got := map[int]int64{}
	for connections := range want {
		got[connections] = HTTPConnectionsHeapBytes(connections)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("heap of the http connections (-want +got):\n%s", diff)
	}
}

func numbered(count, nameBytes, valueBytes int) []string {
	lines := make([]string, 0, count)
	for index := range count {
		lines = append(lines, fmt.Sprintf("K%0*d: %s", nameBytes-1, index, strings.Repeat("v", valueBytes)))
	}
	return lines
}

func TestAHeaderValueCostsNoMoreThanItsShareOfTheBudget(t *testing.T) {
	request := getWithoutAToken(t)
	request.headers = numbered(maxHeaderValues, shortNameBytes, shortValueBytes)
	text := request.encoded()
	reader := bufio.NewReader(bytes.NewReader(text))
	before := heaptest.Allocated()
	parsed, err := http.ReadRequest(reader)
	allocated := heaptest.Allocated() - before
	if err != nil {
		t.Fatalf("parse a header of %d values: %v", maxHeaderValues, err)
	}
	if len(parsed.Header) < maxHeaderValues {
		t.Fatalf("parsed %d header values, want at least %d", len(parsed.Header), maxHeaderValues)
	}
	perValue := (allocated - growthFactor*int64(len(text))) / maxHeaderValues
	t.Logf("%d bytes a value over its text", perValue)
	if perValue <= 0 || perValue > httpHeaderValueBytes {
		t.Errorf("a header value costs %d bytes over its text, want a cost the budget of %d covers", perValue, httpHeaderValueBytes)
	}
}

func exportOfManyNames(t *testing.T) []byte {
	t.Helper()
	request := exportOf(t)
	request.headers = append(request.headers, numbered(distinctHeaders, distinctNameBytes, distinctValueBytes)...)
	request.chunked = true
	stream := bytes.NewBuffer(bytes.TrimSuffix(request.encoded(), []byte("\r\n")))
	for index := range distinctTrailers {
		fmt.Fprintf(stream, "T%03d:\r\n", index)
	}
	stream.WriteString("\r\n")
	return stream.Bytes()
}

func growingRequests(t *testing.T) [][]byte {
	t.Helper()
	var requests [][]byte
	for _, headerBytes := range []int{3_000, 6_500, 13_500, 16_000, 16_000} {
		requests = append(requests, headerOfExactly(t, getWithoutAToken(t), headerBytes).encoded())
	}
	return requests
}

func holdEverything(t *testing.T, port httpPort) {
	t.Helper()
	naming := port.trusting.Clone()
	naming.ServerName = strings.Repeat("a", longServerNameBytes)
	naming.InsecureSkipVerify = true
	conn := port.inner.connect(t)
	records := dialRecords(t, conn, naming)
	client := newRawClient(t, conn)
	client.writers.Go(func() {
		drainAnswers(t, conn)
	})
	export := exportOfManyNames(t)
	last := len(export) - lastRecordShareBytes
	var writes [][]byte
	for _, request := range append(growingRequests(t), export[:last]) {
		writes = append(writes, records.seal(dataRecord, request))
	}
	message := append(messageHeader(certificateMessage, maxCertificateBytes), make([]byte, unfinishedTailBytes-messageHeaderBytes)...)
	client.sendBytes(append(writes, slices.Concat(records.seal(dataRecord, export[last:]), records.seal(handshakeRecord, message)))...)
	synctest.Wait()
}

func TestEverythingEvictedAndOpenConnectionsHoldStaysWithinTheConnectionsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newParkingAcceptor()
		acceptor.parking.Store(true)
		port := serveHTTPPort(t, portFor(DefaultAllMaxConnections, acceptor.accept), true)
		got := fillTwice(t, port, DefaultAllMaxConnections, func() {
			holdEverything(t, port)
		})
		close(acceptor.release)
		want := unfinishedMessageOutcome{
			InFlight: 2 * DefaultAllMaxConnections,
			Open:     DefaultAllMaxConnections,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("connections that hold all they can (-want +got):\n%s", diff)
		}
	})
}
