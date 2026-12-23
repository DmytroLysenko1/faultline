package decodelimit_test

import (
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

type rejection struct {
	Err    error
	Class  error
	Weight int64
}

type rejections struct {
	Seen []rejection
}

func (r *rejections) record(cause, class error, weight int64) {
	r.Seen = append(r.Seen, rejection{
		Err:    cause,
		Class:  class,
		Weight: weight,
	})
}

type countingTarget struct {
	Calls int
}

func (c *countingTarget) UnmarshalProto([]byte) error {
	c.Calls++
	return nil
}

func newCodec(seen *rejections) *decodelimit.Codec {
	return decodelimit.NewCodec(production(), seen.record)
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
			if len(seen.Seen) != 1 || !errors.Is(seen.Seen[0].Err, tt.want) || seen.Seen[0].Weight <= tt.weightOver {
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
	if len(seen.Seen) != 1 || !errors.Is(seen.Seen[0].Err, decodelimit.ErrMalformed) {
		t.Fatalf("onReject saw %+v, want one ErrMalformed", seen.Seen)
	}
	if diff := cmp.Diff(decodelimit.ErrMalformed.Error(), seen.Seen[0].Class.Error()); diff != "" {
		t.Errorf("onReject class (-want +got):\n%s", diff)
	}
	wantCause := "malformed OTLP request: proto: wrong wireType = 0 for field Resource"
	if diff := cmp.Diff(wantCause, seen.Seen[0].Err.Error()); diff != "" {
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
			decodeErr := newCodec(&decodeSeen).Decode(tt.wire, &decoded)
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
				t.Errorf("Decode against Unmarshal (-want +got):\n%s; decode err = %v, unmarshal err = %v", diff, decodeErr, unmarshalErr)
			}
			if !errors.Is(unmarshalErr, tt.want) {
				t.Errorf("Unmarshal err = %v, want %v", unmarshalErr, tt.want)
			}
		})
	}
}
