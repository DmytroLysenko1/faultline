package otlp

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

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
	return request, b.codec.Decode(wire, request)
}

func (b *httpBody) wire() ([]byte, error) {
	source, err := b.decoded()
	if err != nil {
		return nil, b.classify(err)
	}
	wire, err := io.ReadAll(io.LimitReader(source, MaxRecvMsgBytes+1))
	if err != nil {
		return nil, b.classify(err)
	}
	if len(wire) > MaxRecvMsgBytes {
		return nil, fmt.Errorf("decoded body over %d bytes: %w", MaxRecvMsgBytes, errBodyTooLarge)
	}
	return wire, nil
}

func (b *httpBody) decoded() (io.Reader, error) {
	if b.negotiated.Encoding != gzipEncoding {
		return b.transport, nil
	}
	unzipped, err := gzip.NewReader(b.transport)
	if err != nil {
		return nil, fmt.Errorf("open the gzip stream: %w", err)
	}
	return unzipped, nil
}

func (b *httpBody) classify(err error) error {
	if _, tooLarge := errors.AsType[*http.MaxBytesError](b.transport.err); tooLarge {
		return fmt.Errorf("read the body: %w", errors.Join(errBodyTooLarge, err))
	}
	if b.transport.err != nil || b.request.Context().Err() != nil {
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
