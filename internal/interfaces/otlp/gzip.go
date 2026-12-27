package otlp

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/gzip"
	"google.golang.org/grpc/encoding"
	grpcgzip "google.golang.org/grpc/encoding/gzip"
)

var errGzipStreamClosed = errors.New("gzip stream is closed")

type gzipReaders struct {
	idle sync.Pool
}

func (g *gzipReaders) open(source io.Reader) (*gzipStream, error) {
	reader, reused := g.idle.Get().(*gzip.Reader)
	if !reused {
		reader = new(gzip.Reader)
	}
	stream := &gzipStream{
		Reader: reader,
		opened: reader,
		idle:   &g.idle,
	}
	if err := reader.Reset(source); err != nil {
		return nil, errors.Join(err, stream.Close())
	}
	return stream, nil
}

type closedGzipStream struct{}

func (closedGzipStream) Read([]byte) (int, error) {
	return 0, errGzipStreamClosed
}

type gzipStream struct {
	io.Reader
	opened *gzip.Reader
	idle   *sync.Pool
}

func (s *gzipStream) Close() error {
	if s.opened == nil {
		return nil
	}
	reader := s.opened
	s.opened = nil
	s.Reader = closedGzipStream{}
	if err := reader.Reset(nil); err != nil {
		return fmt.Errorf("release the gzip reader: %w", err)
	}
	s.idle.Put(reader)
	return nil
}

type gzipCompressor struct {
	encoding.Compressor
	readers gzipReaders
}

func (c *gzipCompressor) Decompress(source io.Reader) (io.Reader, error) {
	stream, err := c.readers.open(source)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

func init() { //nolint:gochecknoinits // grpc allows RegisterCompressor only during initialization
	encoding.RegisterCompressor(&gzipCompressor{
		Compressor: encoding.GetCompressor(grpcgzip.Name),
	})
}
