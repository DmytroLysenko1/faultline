package otlp

import "bytes"

const (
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

func HTTPConnectionsHeapBytes(maxConnections int) int64 {
	retained := ConnectionLimits(maxConnections).RetainedConnections()
	return int64(maxConnections)*ConnectionHeapBytes + int64(retained)*httpRetainedBytes
}
