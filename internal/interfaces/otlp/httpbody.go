package otlp

import (
	"bytes"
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
	reader io.Reader
	err    error
}

func (t *transportReader) Read(p []byte) (int, error) {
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

type httpBodySource struct {
	writer     http.ResponseWriter
	request    *http.Request
	negotiated negotiatedBody
	codec      *decodelimit.Codec
	holdLimit  time.Duration
	abort      func()
}

func newHTTPBody(source httpBodySource) *httpBody {
	return &httpBody{
		transport: &transportReader{
			reader: http.MaxBytesReader(source.writer, source.request.Body, MaxRecvMsgBytes),
		},
		negotiated: source.negotiated,
		request:    source.request,
		codec:      source.codec,
		holdLimit:  source.holdLimit,
		abort:      source.abort,
	}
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
	buffer := b.buffer()
	if _, err := buffer.ReadFrom(io.LimitReader(source, MaxRecvMsgBytes+1)); err != nil {
		return nil, b.classify(err)
	}
	if buffer.Len() > MaxRecvMsgBytes {
		return nil, fmt.Errorf("decoded body over %d bytes: %w", MaxRecvMsgBytes, errBodyTooLarge)
	}
	return buffer.Bytes(), nil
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

func (b *httpBody) buffer() *bytes.Buffer {
	buffer := &bytes.Buffer{}
	if b.negotiated.Encoding == identityEncoding && b.negotiated.Length > 0 {
		buffer.Grow(int(b.negotiated.Length) + bytes.MinRead)
	}
	return buffer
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
	dog := armWatchdog(b.holdLimit, b.abort)
	_, err := io.Copy(io.Discard, io.LimitReader(b.transport, MaxRecvMsgBytes+1))
	if dog.stop() {
		return fmt.Errorf("discard the body: %w", errors.Join(errBodyInterrupted, err))
	}
	if err != nil {
		return b.classify(err)
	}
	return nil
}

func (b *httpBody) export() exportBody {
	return exportBody{
		read:  b.read,
		abort: b.abort,
	}
}
