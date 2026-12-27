package otlptest

import (
	"bytes"
	"compress/gzip"
	"testing"
)

const (
	GzipFlagsByte       = 3
	GzipReservedFlag    = 0x80
	GzipChecksumFromEnd = 8
)

func Gzip(tb testing.TB, members ...[]byte) []byte {
	tb.Helper()
	var stream bytes.Buffer
	for _, member := range members {
		writer := gzip.NewWriter(&stream)
		if _, err := writer.Write(member); err != nil {
			tb.Fatalf("gzip a member: %v", err)
		}
		if err := writer.Close(); err != nil {
			tb.Fatalf("close a gzip member: %v", err)
		}
	}
	return stream.Bytes()
}
