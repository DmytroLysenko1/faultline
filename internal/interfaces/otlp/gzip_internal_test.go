package otlp

import (
	"bytes"
	stdgzip "compress/gzip"
	"errors"
	"io"
	"runtime"
	"testing"
	"weak"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/encoding"
	grpcgzip "google.golang.org/grpc/encoding/gzip"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	gzipHeaderBytes  = 10
	gzipFlagsOffset  = 3
	gzipReservedFlag = 0x80
	gzipReservedMask = 0xe0
	gzipExtraFlag    = 0x04
	gzipNameFlag     = 0x08
	gzipLongName     = 600
	paddingBytes     = 4
	parallelClients  = 8
	streamsPerClient = 50
	wirePerClient    = 8 << 10
	pooledAttempts   = 100
)

var errOtherStream = errors.New("the stream of another client was read")

var gzipMemberStart = []byte{0x1f, 0x8b, 8}

type unzipped struct {
	Accepted bool
	Bytes    int
}

type gzipCase struct {
	name string
	args []byte
	want unzipped
}

func withHeader(stream []byte, flag byte, fields ...byte) []byte {
	changed := bytes.Clone(stream[:gzipHeaderBytes])
	changed[gzipFlagsOffset] |= flag
	changed = append(changed, fields...)
	return append(changed, stream[gzipHeaderBytes:]...)
}

func gzipCases(tb testing.TB) []gzipCase {
	tb.Helper()
	wire := otlptest.Encode(tb, oneSpan())
	stream := gzipped(tb, wire)
	whole := unzipped{
		Accepted: true,
		Bytes:    len(wire),
	}
	badLength := bytes.Clone(stream)
	badLength[len(badLength)-1] ^= 1
	badDeflate := bytes.Clone(stream)
	badDeflate[gzipHeaderBytes] |= 0x07
	return []gzipCase{
		{
			name: "whole stream",
			args: stream,
			want: whole,
		},
		{
			name: "no bytes",
		},
		{
			name: "cut header",
			args: stream[:gzipHeaderBytes-1],
		},
		{
			name: "cut data",
			args: stream[:len(stream)/2],
		},
		{
			name: "cut trailer",
			args: stream[:len(stream)-1],
		},
		{
			name: "wrong length in the trailer",
			args: badLength,
		},
		{
			name: "reserved deflate block type",
			args: badDeflate,
		},
		{
			name: "two members",
			args: gzipped(tb, wire, wire),
			want: unzipped{
				Accepted: true,
				Bytes:    2 * len(wire),
			},
		},
		{
			name: "second member cut",
			args: append(bytes.Clone(stream), stream[:len(stream)/2]...),
		},
		{
			name: "zero padding after the stream",
			args: append(bytes.Clone(stream), make([]byte, paddingBytes)...),
		},
		{
			name: "extra field in the header",
			args: withHeader(stream, gzipExtraFlag, 2, 0, 'o', 'k'),
			want: whole,
		},
		{
			name: "extra field longer than the stream",
			args: withHeader(stream, gzipExtraFlag, 0xff, 0xff),
		},
		{
			name: "file name in the header",
			args: withHeader(stream, gzipNameFlag, 'o', 'k', 0),
			want: whole,
		},
		{
			name: "file name without an end",
			args: withHeader(stream, gzipNameFlag, bytes.Repeat([]byte{'n'}, gzipLongName)...),
		},
	}
}

func readUnzipped(source io.Reader, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(source, MaxRecvMsgBytes+1))
}

func readPooled(readers *gzipReaders, stream []byte) ([]byte, error) {
	opened, err := readers.open(bytes.NewReader(stream))
	if err != nil {
		return nil, err
	}
	content, err := readUnzipped(opened, nil)
	return content, errors.Join(err, opened.Close())
}

func outcomeOf(content []byte, err error) unzipped {
	if err != nil {
		return unzipped{}
	}
	return unzipped{
		Accepted: true,
		Bytes:    len(content),
	}
}

func TestGzipStreamsAreReadAsTheStandardLibraryReadsThem(t *testing.T) {
	readers := &gzipReaders{}
	for _, tt := range gzipCases(t) {
		t.Run(tt.name, func(t *testing.T) {
			content, err := readPooled(readers, tt.args)
			if diff := cmp.Diff(tt.want, outcomeOf(content, err)); diff != "" {
				t.Errorf("outcome mismatch (-want +got), error %v:\n%s", err, diff)
			}
			standard, err := readUnzipped(stdgzip.NewReader(bytes.NewReader(tt.args)))
			if diff := cmp.Diff(outcomeOf(standard, err), outcomeOf(content, err)); diff != "" {
				t.Errorf("the standard library reads it otherwise (-standard +got):\n%s", diff)
			}
			if err == nil && !bytes.Equal(standard, content) {
				t.Error("the standard library reads other bytes")
			}
		})
	}
}

func TestAReservedGzipFlagIsRefusedUnlikeInTheStandardLibrary(t *testing.T) {
	wire := encodedSpans(t)
	stream := withHeader(gzipped(t, wire), gzipReservedFlag)
	if _, err := readPooled(&gzipReaders{}, stream); !errors.Is(err, stdgzip.ErrHeader) {
		t.Errorf("err = %v, want %v", err, stdgzip.ErrHeader)
	}
	standard, err := readUnzipped(stdgzip.NewReader(bytes.NewReader(stream)))
	want := unzipped{
		Accepted: true,
		Bytes:    len(wire),
	}
	if diff := cmp.Diff(want, outcomeOf(standard, err)); diff != "" {
		t.Errorf("the standard library no longer reads a reserved flag (-want +got):\n%s", diff)
	}
}

func namesAReservedFlag(stream []byte) bool {
	for rest := stream; ; {
		at := bytes.Index(rest, gzipMemberStart)
		if at < 0 || at+gzipFlagsOffset >= len(rest) {
			return false
		}
		if rest[at+gzipFlagsOffset]&gzipReservedMask != 0 {
			return true
		}
		rest = rest[at+1:]
	}
}

func FuzzGzipAgreesWithTheStandardLibrary(f *testing.F) {
	for _, tt := range gzipCases(f) {
		f.Add(tt.args)
	}
	readers := &gzipReaders{}
	f.Fuzz(func(t *testing.T, stream []byte) {
		content, err := readPooled(readers, stream)
		standard, standardErr := readUnzipped(stdgzip.NewReader(bytes.NewReader(stream)))
		if errors.Is(err, stdgzip.ErrHeader) && namesAReservedFlag(stream) {
			return
		}
		if (err == nil) != (standardErr == nil) {
			t.Fatalf("err = %v, the standard library says %v", err, standardErr)
		}
		if err == nil && !bytes.Equal(standard, content) {
			t.Fatalf("%d bytes differ from the %d of the standard library", len(content), len(standard))
		}
	})
}

func abandonAStream(t *testing.T, readers *gzipReaders, stream []byte) {
	t.Helper()
	abandoned, err := readers.open(bytes.NewReader(stream))
	if err != nil {
		t.Fatalf("open the first stream: %v", err)
	}
	if _, err := io.ReadFull(abandoned, make([]byte, gzipBombReadLimit)); err != nil {
		t.Fatalf("read a part of the first stream: %v", err)
	}
	if err := abandoned.Close(); err != nil {
		t.Fatalf("close the first stream: %v", err)
	}
}

func TestAReusedGzipReaderForgetsAnAbandonedStream(t *testing.T) {
	readers := &gzipReaders{}
	long := gzipped(t, make([]byte, MaxRecvMsgBytes))
	wire := encodedSpans(t)
	next := gzipped(t, wire)
	for range pooledAttempts {
		abandonAStream(t, readers, long)
		content, err := readPooled(readers, next)
		if err != nil {
			t.Fatalf("read the second stream: %v", err)
		}
		if diff := cmp.Diff(wire, content); diff != "" {
			t.Fatalf("second stream mismatch (-want +got):\n%s", diff)
		}
	}
}

func TestAClosedGzipStreamNeverTouchesThePooledReader(t *testing.T) {
	wire := encodedSpans(t)
	stream := gzipped(t, wire)
	readers := &gzipReaders{}
	closed, err := readers.open(bytes.NewReader(stream))
	if err != nil {
		t.Fatalf("open the first stream: %v", err)
	}
	if err := errors.Join(closed.Close(), closed.Close()); err != nil {
		t.Fatalf("close twice: %v", err)
	}
	first, firstErr := readers.open(bytes.NewReader(stream))
	second, secondErr := readers.open(bytes.NewReader(stream))
	if err := errors.Join(firstErr, secondErr); err != nil {
		t.Fatalf("open two streams at once: %v", err)
	}
	if _, err := closed.Read(make([]byte, 1)); !errors.Is(err, errGzipStreamClosed) {
		t.Errorf("read after close: err = %v, want %v", err, errGzipStreamClosed)
	}
	for _, open := range []*gzipStream{first, second} {
		content, err := io.ReadAll(open)
		if err := errors.Join(err, open.Close()); err != nil {
			t.Errorf("read one of two open streams: %v", err)
		}
		if diff := cmp.Diff(wire, content); diff != "" {
			t.Errorf("one of two open streams mismatch (-want +got):\n%s", diff)
		}
	}
}

func TestParallelGzipStreamsNeverShareAReader(t *testing.T) {
	readers := &gzipReaders{}
	var clients errgroup.Group
	for client := range parallelClients {
		wire := bytes.Repeat([]byte{byte(client)}, wirePerClient*(client+1))
		stream := gzipped(t, wire)
		clients.Go(func() error {
			for range streamsPerClient {
				content, err := readPooled(readers, stream)
				if err != nil {
					return err
				}
				if !bytes.Equal(wire, content) {
					return errOtherStream
				}
			}
			return nil
		})
	}
	if err := clients.Wait(); err != nil {
		t.Errorf("a client in parallel: %v", err)
	}
}

func TestASecondCloseReturnsNoReader(t *testing.T) {
	stream := gzipped(t, encodedSpans(t))
	readers := &gzipReaders{}
	for range pooledAttempts {
		opened, err := readers.open(bytes.NewReader(stream))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if err := opened.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		readers.idle.Get()
		if err := opened.Close(); err != nil {
			t.Fatalf("close again: %v", err)
		}
		if readers.idle.Get() != nil {
			t.Fatal("a second close put the reader into the pool again")
		}
	}
}

func openAndClose(t *testing.T, readers *gzipReaders) weak.Pointer[bytes.Reader] {
	t.Helper()
	source := bytes.NewReader(gzipped(t, encodedSpans(t)))
	opened, err := readers.open(source)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := opened.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return weak.Make(source)
}

func TestAnIdleGzipReaderHoldsNoRequest(t *testing.T) {
	readers := &gzipReaders{}
	for range pooledAttempts {
		request := openAndClose(t, readers)
		idle := readers.idle.Get()
		if idle == nil {
			continue
		}
		runtime.GC()
		if request.Value() != nil {
			t.Error("the request body is still reachable after its stream was closed")
		}
		runtime.KeepAlive(idle)
		return
	}
	t.Fatalf("no reader came back to the pool in %d streams", pooledAttempts)
}

func TestGRPCGetsNoReaderForAStreamThatIsNotGzip(t *testing.T) {
	compressor := &gzipCompressor{}

	source, err := compressor.Decompress(bytes.NewReader([]byte("not gzip at all")))

	if source != nil || !errors.Is(err, stdgzip.ErrHeader) {
		t.Errorf("Decompress = %T, %v; want no reader and %v", source, err, stdgzip.ErrHeader)
	}
}

func TestGRPCUnzipsWithThePooledReaderAndZipsAsBefore(t *testing.T) {
	registered, replaced := encoding.GetCompressor(grpcgzip.Name).(*gzipCompressor)
	if !replaced {
		t.Fatalf("gzip of grpc is %T, want the pooled reader", encoding.GetCompressor(grpcgzip.Name))
	}
	wire := encodedSpans(t)
	var zipped bytes.Buffer
	writer, err := registered.Compress(&zipped)
	if err != nil {
		t.Fatalf("Compress: %v", err)
	}
	if _, err := writer.Write(wire); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close the writer: %v", err)
	}
	if diff := cmp.Diff(gzipped(t, wire), zipped.Bytes()); diff != "" {
		t.Errorf("the answer is zipped otherwise than by the standard library (-want +got):\n%s", diff)
	}
	source, err := registered.Decompress(&zipped)
	content, err := readUnzipped(source, err)
	if err != nil {
		t.Fatalf("Decompress: %v", err)
	}
	if diff := cmp.Diff(wire, content); diff != "" {
		t.Errorf("round trip mismatch (-want +got):\n%s", diff)
	}
}
