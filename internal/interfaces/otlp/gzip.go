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
		reader: reader,
		idle:   &g.idle,
	}
	if err := reader.Reset(source); err != nil {
		return nil, errors.Join(err, stream.Close())
	}
	return stream, nil
}

type gzipStream struct {
	reader *gzip.Reader
	idle   *sync.Pool
}

func (s *gzipStream) Read(p []byte) (int, error) {
	if s.reader == nil {
		return 0, errGzipStreamClosed
	}
	return s.reader.Read(p) //nolint:wrapcheck // callers compare the read error with io.EOF
}

func (s *gzipStream) Close() error {
	if s.reader == nil {
		return nil
	}
	reader := s.reader
	s.reader = nil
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

func init() {
	encoding.RegisterCompressor(&gzipCompressor{
		Compressor: encoding.GetCompressor(grpcgzip.Name),
	})
}
