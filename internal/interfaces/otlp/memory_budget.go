package otlp

import (
	"bytes"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const (
	ExportHeapRatio               = 11
	ConnectionHeapBytes           = 80 << 10
	RefusalHeapBaseBytes          = 12 << 20
	RefusalHeapPerConnectionBytes = 2 << 20

	growthFactor = 2

	httpTLSRecordBytes        = 16_645
	httpRecordReadBytes       = httpTLSRecordBytes + bytes.MinRead
	httpRecordBufferBytes     = growthFactor * growthFactor * httpRecordReadBytes
	httpReceivedBudgets       = 2
	httpMessageBufferBytes    = growthFactor * httpReceivedBudgets * receivedBudgetBytes
	httpServerNameBytes       = handshakeBudgetBytes
	httpHelloExpansion        = 16
	httpHelloBytes            = httpHelloExpansion * handshakeBudgetBytes
	httpHeaderValueBytes      = 160
	httpHeaderTextBytes       = growthFactor * readBudgetBytes
	httpHeaderBytes           = httpHeaderTextBytes + maxHeaderValues*httpHeaderValueBytes
	httpBufferBytes           = 4 << 10
	httpBuffers               = 4
	httpBuffersBytes          = httpBuffers * httpBufferBytes
	httpConnectionStructBytes = 12 << 10
	httpPoolGenerations       = 2
	httpPooledBytes           = httpHeaderTextBytes + httpBuffersBytes

	httpSecureBytes     = httpRecordBufferBytes + httpMessageBufferBytes + httpServerNameBytes
	httpConnectionBytes = httpSecureBytes + max(httpHelloBytes, httpHeaderBytes) + httpBuffersBytes + httpConnectionStructBytes
	httpRetainedBytes   = httpConnectionBytes + httpPoolGenerations*httpPooledBytes
)

func WorstHeapBytes() int64 {
	return RequestSlots * MaxRecvMsgBytes * ExportHeapRatio
}

func ConnectionsHeapBytes(maxConnections int) int64 {
	return openConnectionsHeapBytes(maxConnections) + RefusalHeapBaseBytes
}

func openConnectionsHeapBytes(maxConnections int) int64 {
	return int64(maxConnections) * (ConnectionHeapBytes + RefusalHeapPerConnectionBytes)
}

func HTTPConnectionsHeapBytes(maxConnections int) int64 {
	retained := ConnectionLimits(maxConnections).RetainedConnections()
	return int64(maxConnections)*ConnectionHeapBytes + int64(retained)*httpRetainedBytes
}

func ConnectionsShare(maxConnections int) membudget.Share {
	return shareOf(maxConnections, openConnectionsHeapBytes)
}

func HTTPConnectionsShare(maxConnections int) membudget.Share {
	return shareOf(maxConnections, HTTPConnectionsHeapBytes)
}

func shareOf(maxConnections int, heapBytes func(connections int) int64) membudget.Share {
	return membudget.Share{
		Bytes: heapBytes(maxConnections),
		Least: heapBytes(connlimit.MinConnections),
		Each:  heapBytes(1),
	}
}
