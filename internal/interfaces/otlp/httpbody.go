package otlp

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc/mem"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

var (
	errBadGzip         = errors.New("request body is not a valid gzip stream")
	errBodyInterrupted = errors.New("request body was interrupted")
)

type transportReader struct {
	reader  io.Reader
	started bool
	err     error
}

func (t *transportReader) Read(p []byte) (int, error) {
	t.started = true
	n, err := t.reader.Read(p)
	if err != nil && t.err == nil && !errors.Is(err, io.EOF) {
		t.err = err
	}
	return n, err
}

type httpBody struct {
	transport  *transportReader
	negotiated negotiatedBody
	gzip       *gzipReaders
	buffers    mem.BufferPool
	request    *http.Request
	codec      *decodelimit.Codec
	holdLimit  time.Duration
	abort      func()
}

func (b *httpBody) read() (ptraceotlp.ExportRequest, error) {
	request := ptraceotlp.NewExportRequest()
	wire, err := b.wire()
	if err != nil {
		return request, err
	}
	defer wire.Free()
	return request, b.codec.Decode(wire.ReadOnlyData(), request)
}

func (b *httpBody) wire() (mem.Buffer, error) {
	chunks, err := b.chunks()
	defer chunks.Free()
	if err != nil {
		return nil, err
	}
	return chunks.MaterializeToBuffer(b.buffers), nil
}

func (b *httpBody) chunks() (mem.BufferSlice, error) {
	if b.negotiated.Encoding != gzipEncoding {
		return b.limited(b.transport)
	}
	unzipped, err := b.gzip.open(b.transport)
	if err != nil {
		return nil, b.classify(fmt.Errorf("open the gzip stream: %w", err))
	}
	chunks, err := b.limited(unzipped)
	return chunks, errors.Join(err, unzipped.Close())
}

func (b *httpBody) limited(source io.Reader) (mem.BufferSlice, error) {
	chunks, err := mem.ReadAll(io.LimitReader(source, MaxRecvMsgBytes+1), b.buffers)
	if err != nil {
		return chunks, b.classify(err)
	}
	if chunks.Len() > MaxRecvMsgBytes {
		return chunks, fmt.Errorf("decoded body over %d bytes: %w", MaxRecvMsgBytes, errBodyTooLarge)
	}
	return chunks, nil
}

func (b *httpBody) classify(err error) error {
	if _, tooLarge := errors.AsType[*http.MaxBytesError](b.transport.err); tooLarge {
		return fmt.Errorf("read the body: %w", errors.Join(errBodyTooLarge, err))
	}
	if b.transport.err != nil {
		return fmt.Errorf("read the body: %w", errors.Join(errBodyInterrupted, err))
	}
	return fmt.Errorf("read the body: %w", errors.Join(errBadGzip, err))
}

func (b *httpBody) discard() error {
	if b.awaitsContinue() {
		return nil
	}
	fired, err := watched(b.holdLimit, b.abort, b.drain)
	if !fired && err == nil {
		return nil
	}
	return fmt.Errorf("discard the body: %w", errors.Join(errBodyInterrupted, err))
}

func (b *httpBody) awaitsContinue() bool {
	return !b.transport.started && b.request.Header.Get(expectHeader.String()) != ""
}

func (b *httpBody) drain() error {
	if _, err := io.Copy(io.Discard, io.LimitReader(b.request.Body, MaxRecvMsgBytes+1)); err != nil {
		return fmt.Errorf("drain the body: %w", err)
	}
	return nil
}

func (b *httpBody) export() exportBody {
	return exportBody{
		read:  b.read,
		abort: b.abort,
	}
}
