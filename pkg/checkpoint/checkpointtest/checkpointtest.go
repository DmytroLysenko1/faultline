package checkpointtest

import (
	"bytes"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

func Section(tb testing.TB, version uint32, tag checkpoint.Tag, write func(w *checkpoint.Writer)) []byte {
	tb.Helper()
	var out bytes.Buffer
	w := checkpoint.NewWriter(&out, version)
	w.Begin(tag)
	write(w)
	w.End()
	if err := w.Err(); err != nil {
		tb.Fatalf("write section %d: %v", tag, err)
	}
	return out.Bytes()
}
