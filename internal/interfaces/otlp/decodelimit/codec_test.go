package decodelimit_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

type rejections struct {
	Seen []decodelimit.Rejection
}

func (r *rejections) record(rejected decodelimit.Rejection) {
	r.Seen = append(r.Seen, rejected)
}

type countingTarget struct {
	Calls int
}

func (c *countingTarget) UnmarshalProto([]byte) error {
	c.Calls++
	return nil
}

func newCodec(seen *rejections) *decodelimit.Codec {
	return decodelimit.NewCodec(mem.DefaultBufferPool(), production(), seen.record)
}

func buffers(wire []byte) mem.BufferSlice {
	return mem.BufferSlice{
		mem.SliceBuffer(wire),
	}
}

func TestCodecRejectsBeforeDecoding(t *testing.T) {
	tests := []struct {
		name       string
		wire       []byte
		want       error
		weightOver int64
	}{
		{
			name:       "too heavy",
			wire:       otlptest.SpanBomb(bombSpans),
			want:       decodelimit.ErrTooHeavy,
			weightOver: realLimit,
		},
		{
			name: "bomb hidden in a group",
			wire: otlptest.HiddenInGroup(otlptest.SpanBomb(bombSpans)),
			want: decodelimit.ErrMalformed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var seen rejections
			target := &countingTarget{}
			err := newCodec(&seen).Unmarshal(buffers(tt.wire), target)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			if target.Calls != 0 {
				t.Errorf("UnmarshalProto called %d times for a rejected request, want 0", target.Calls)
			}
			if len(seen.Seen) != 1 || !errors.Is(seen.Seen[0].Cause, tt.want) || seen.Seen[0].Weight <= tt.weightOver {
				t.Errorf("onReject saw %+v, want one %v with a weight over %d", seen.Seen, tt.want, tt.weightOver)
			}
			if diff := cmp.Diff(tt.want.Error(), seen.Seen[0].Class.Error()); diff != "" {
				t.Errorf("onReject class (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.want.Error(), err.Error()); diff != "" {
				t.Errorf("error for the client (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCodecReportsBytesPdataRejectsAsMalformed(t *testing.T) {
	var seen rejections
	wrongWireType := message(1, varint(1))
	err := newCodec(&seen).Unmarshal(buffers(wrongWireType), new(ptraceotlp.NewExportRequest()))
	if !errors.Is(err, decodelimit.ErrMalformed) {
		t.Fatalf("err = %v, want %v", err, decodelimit.ErrMalformed)
	}
	if diff := cmp.Diff("malformed OTLP request", err.Error()); diff != "" {
		t.Errorf("error for the client (-want +got):\n%s", diff)
	}
	if len(seen.Seen) != 1 || !errors.Is(seen.Seen[0].Cause, decodelimit.ErrMalformed) {
		t.Fatalf("onReject saw %+v, want one ErrMalformed", seen.Seen)
	}
	if diff := cmp.Diff(decodelimit.ErrMalformed.Error(), seen.Seen[0].Class.Error()); diff != "" {
		t.Errorf("onReject class (-want +got):\n%s", diff)
	}
	wantCause := "malformed OTLP request: proto: wrong wireType = 0 for field Resource"
	if diff := cmp.Diff(wantCause, seen.Seen[0].Cause.Error()); diff != "" {
		t.Errorf("error for the log (-want +got):\n%s", diff)
	}
}

func TestCodecDecodesLegitimateRequests(t *testing.T) {
	var seen rejections
	request := ptraceotlp.NewExportRequest()
	if err := newCodec(&seen).Unmarshal(buffers(demoRequest(t)), &request); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if request.Traces().SpanCount() == 0 {
		t.Errorf("decoded request has no spans")
	}
	if len(seen.Seen) != 0 {
		t.Errorf("onReject called for a legitimate request: %+v", seen.Seen)
	}
}

const pooledSpans = 500

func TestAGRPCRequestKeepsNothingOfItsReturnedBuffers(t *testing.T) {
	wire := otlptest.Encode(t, otlptest.NumberedSpans(pooledSpans))
	half := len(wire) / 2
	tests := []struct {
		name string
		args [][]byte
	}{
		{
			name: "one buffer",
			args: [][]byte{wire},
		},
		{
			name: "several buffers",
			args: [][]byte{wire[:half], wire[half:]},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var seen rejections
			pool := otlptest.NewStrictBuffers(t)
			codec := decodelimit.NewCodec(pool, production(), seen.record)
			var received mem.BufferSlice
			for _, part := range tt.args {
				received = append(received, mem.Copy(part, pool))
			}
			request := ptraceotlp.NewExportRequest()

			err := codec.Unmarshal(received, &request)
			received.Free()

			if err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			pool.AssertAllReturned()
			if !bytes.Equal(wire, otlptest.Encode(t, request.Traces())) {
				t.Error("the request changed when its buffers were overwritten")
			}
		})
	}
}

type lentWhileDecoding struct {
	pool *otlptest.StrictBuffers
	lent int
}

func (l *lentWhileDecoding) UnmarshalProto([]byte) error {
	l.lent = l.pool.Lent()
	return nil
}

func TestOnlyTheJoinedBufferIsHeldWhileARequestIsDecoded(t *testing.T) {
	pool := otlptest.NewStrictBuffers(t)
	var seen rejections
	codec := decodelimit.NewCodec(pool, production(), seen.record)
	wire := otlptest.Encode(t, otlptest.NumberedSpans(pooledSpans))
	half := len(wire) / 2
	target := &lentWhileDecoding{
		pool: pool,
	}

	err := codec.DecodeAndFree(mem.BufferSlice{mem.Copy(wire[:half], pool), mem.Copy(wire[half:], pool)}, target)

	if err != nil {
		t.Fatalf("DecodeAndFree: %v", err)
	}
	if target.lent != 1 {
		t.Errorf("buffers lent while decoding = %d, want 1", target.lent)
	}
	pool.AssertAllReturned()
}

func TestCodecDelegatesMessagesItDoesNotOwn(t *testing.T) {
	var seen rejections
	codec := newCodec(&seen)
	original := durationpb.New(time.Second)
	encoded, err := codec.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want, err := proto.Marshal(original)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	if diff := cmp.Diff(want, encoded.Materialize()); diff != "" {
		t.Errorf("delegated marshal (-want +got):\n%s", diff)
	}
	decoded := &durationpb.Duration{}
	if err := codec.Unmarshal(encoded, decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if diff := cmp.Diff(original.AsDuration(), decoded.AsDuration()); diff != "" {
		t.Errorf("delegated round trip (-want +got):\n%s", diff)
	}
	if err := codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer("\xff")}, decoded); err == nil {
		t.Error("Unmarshal of a broken message = nil, want the error of the standard codec")
	}
	if diff := cmp.Diff("proto", codec.Name()); diff != "" {
		t.Errorf("codec name (-want +got):\n%s", diff)
	}
}

func TestCodecMarshalsAnExportResponse(t *testing.T) {
	var seen rejections
	response := ptraceotlp.NewExportResponse()
	response.PartialSuccess().SetRejectedSpans(3)
	encoded, err := newCodec(&seen).Marshal(response)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	decoded := ptraceotlp.NewExportResponse()
	if err := decoded.UnmarshalProto(encoded.Materialize()); err != nil {
		t.Fatalf("UnmarshalProto: %v", err)
	}
	if diff := cmp.Diff(int64(3), decoded.PartialSuccess().RejectedSpans()); diff != "" {
		t.Errorf("rejected spans (-want +got):\n%s", diff)
	}
}

func TestDecodeJudgesABufferAsUnmarshalJudgesItsFrames(t *testing.T) {
	tests := []struct {
		name string
		wire []byte
		want error
	}{
		{
			name: "too heavy",
			wire: otlptest.SpanBomb(bombSpans),
			want: decodelimit.ErrTooHeavy,
		},
		{
			name: "malformed",
			wire: message(1, varint(1)),
			want: decodelimit.ErrMalformed,
		},
		{
			name: "legitimate",
			wire: demoRequest(t),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var decodeSeen, unmarshalSeen rejections
			decoded := ptraceotlp.NewExportRequest()
			unmarshalled := ptraceotlp.NewExportRequest()
			decodeErr := newCodec(&decodeSeen).DecodeAndFree(buffers(tt.wire), &decoded)
			unmarshalErr := newCodec(&unmarshalSeen).Unmarshal(buffers(tt.wire), &unmarshalled)
			type outcome struct {
				Rejected bool
				Spans    int
				Reports  int
			}
			want := outcome{
				Rejected: tt.want != nil,
				Spans:    unmarshalled.Traces().SpanCount(),
				Reports:  len(unmarshalSeen.Seen),
			}
			got := outcome{
				Rejected: errors.Is(decodeErr, tt.want) && decodeErr != nil,
				Spans:    decoded.Traces().SpanCount(),
				Reports:  len(decodeSeen.Seen),
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("DecodeAndFree against Unmarshal (-want +got):\n%s; decode err = %v, unmarshal err = %v", diff, decodeErr, unmarshalErr)
			}
			if !errors.Is(unmarshalErr, tt.want) {
				t.Errorf("Unmarshal err = %v, want %v", unmarshalErr, tt.want)
			}
		})
	}
}
