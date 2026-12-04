package natsjs

const (
	writeBufferFlushBytes        int64 = 32 << 10
	controlLineBytes             int64 = 4 << 10
	writeBufferMarginNumerator   int64 = 5
	writeBufferMarginDenominator int64 = 4
)

func WriteBufferBytes(message int64) int64 {
	held := message + writeBufferFlushBytes + controlLineBytes
	return (held*writeBufferMarginNumerator + writeBufferMarginDenominator - 1) / writeBufferMarginDenominator
}
