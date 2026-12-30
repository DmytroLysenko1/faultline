package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const unlimitedRate = 1_000_000_000

func TestAZeroVerdictDoesNotPanic(t *testing.T) {
	settings := benchOptions()
	gate := otlptest.Gate(t, admission.Limits{
		Slots:             RequestSlots,
		MinShare:          MinTokenShare,
		ActiveWindow:      ActiveTokenWindow,
		WaitingWindow:     WaitingTokenWindow,
		RequestsPerSecond: unlimitedRate,
	})
	receiver := &countingAcceptor{}
	export := grpcExport{
		export: guardedExport{
			gate:      NewTap(otlptest.Admitting(), settings),
			admission: gate,
			receiver:  receiver,
			events:    newEvents(settings),
			holdLimit: settings.SlotHoldLimit,
		},
	}
	decoded := 0
	_, err := export.handle(nil, t.Context(), func(any) error {
		decoded++
		return nil
	}, nil)
	type outcome struct {
		Code     codes.Code
		Decoded  int
		Accepted int
		Admitted uint64
	}
	want := outcome{
		Code: codes.Internal,
	}
	got := outcome{
		Code:     status.Code(err),
		Decoded:  decoded,
		Accepted: receiver.accepted,
		Admitted: gate.Stats().Admitted,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("a stream without a verdict (-want +got):\n%s", diff)
	}
}

func TestTheServerCodecLeavesOtherMessagesToTheStandardOne(t *testing.T) {
	codec := grpcCodec{
		Codec: decodeCodec(newEvents(benchOptions())),
	}
	wire, err := codec.Marshal(durationpb.New(time.Second))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got := &durationpb.Duration{}
	if err := codec.Unmarshal(wire, got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if diff := cmp.Diff(time.Second, got.AsDuration()); diff != "" {
		t.Errorf("a message that is no export (-want +got):\n%s", diff)
	}
	cutVarint := mem.BufferSlice{
		mem.SliceBuffer{0x08},
	}
	if err := codec.Unmarshal(cutVarint, got); !errors.Is(err, proto.Error) {
		t.Errorf("a broken message that is no export = %v, want the refusal of the standard codec", err)
	}
}

type countingAcceptor struct {
	accepted int
}

func (c *countingAcceptor) accept(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	c.accepted++
	return ingest.AcceptResult{}, nil
}

func TestABodyDecodedAfterTheHoldLimitIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		settings := benchOptions()
		gate := otlptest.Gate(t, AdmissionLimits(unlimitedRate))
		tap := NewTap(otlptest.Admitting(), settings)
		receiver := &countingAcceptor{}
		export := grpcExport{
			export: guardedExport{
				gate:      tap,
				admission: gate,
				receiver:  receiver,
				events:    newEvents(settings),
				holdLimit: settings.SlotHoldLimit,
			},
		}
		ctx := tap.decide(t.Context(), metadata.Pairs(authorizationHeader, "Bearer "+otlptest.Token))
		_, err := export.handle(nil, ctx, func(any) error {
			time.Sleep(settings.SlotHoldLimit + time.Second)
			return nil
		}, nil)
		type outcome struct {
			Code     codes.Code
			Accepted int
			TooSlow  uint64
			InUse    int
		}
		want := outcome{
			Code:    codes.Canceled,
			TooSlow: 1,
		}
		stats := gate.Stats()
		got := outcome{
			Code:     status.Code(err),
			Accepted: receiver.accepted,
			TooSlow:  stats.TooSlow,
			InUse:    stats.InUse,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a body decoded without error 1 s after the hold limit (-want +got):\n%s", diff)
		}
	})
}

type tooSlowRecord struct {
	Level      string  `json:"level"`
	Message    string  `json:"msg"`
	Suppressed float64 `json:"suppressed_requests"`
}

func tooSlowRecords(t *testing.T, logs *bytes.Buffer) []tooSlowRecord {
	t.Helper()
	var records []tooSlowRecord
	for line := range bytes.Lines(logs.Bytes()) {
		var record tooSlowRecord
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("log line is not JSON: %v\n%s", err, line)
		}
		records = append(records, record)
	}
	return records
}

func TestSlowBodiesWriteOneWarnPerInterval(t *testing.T) {
	logs := &bytes.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	shared := newEvents(DefaultOptions(slog.New(slog.NewJSONHandler(logs, nil)), clock))
	shared.bodyTooSlow(t.Context(), grantedTokenID, admission.ErrSlotHeldTooLong)
	clock.Advance(500 * time.Millisecond)
	shared.bodyTooSlow(t.Context(), grantedTokenID, admission.ErrSlotHeldTooLong)
	withinASecond := tooSlowRecords(t, logs)
	clock.Advance(LogInterval)
	shared.bodyTooSlow(t.Context(), grantedTokenID, admission.ErrSlotHeldTooLong)
	type outcome struct {
		WithinASecond []tooSlowRecord
		AfterInterval []tooSlowRecord
	}
	first := tooSlowRecord{
		Level:   logtest.LevelWarn,
		Message: "otlp.export.too_slow",
	}
	want := outcome{
		WithinASecond: []tooSlowRecord{first},
		AfterInterval: []tooSlowRecord{
			first,
			{
				Level:      logtest.LevelWarn,
				Message:    "otlp.export.too_slow",
				Suppressed: 1,
			},
		},
	}
	got := outcome{
		WithinASecond: withinASecond,
		AfterInterval: tooSlowRecords(t, logs),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("two slow bodies 500 ms apart, then one after the log interval (-want +got):\n%s", diff)
	}
}

func TestARefusalForAnUnknownReasonIsInternal(t *testing.T) {
	logs := &bytes.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	shared := newEvents(DefaultOptions(slog.New(slog.NewJSONHandler(logs, nil)), clock))
	refusal := admission.RejectionError{
		Reason: admission.ReasonCount,
	}
	failure := admissionFailureOf(refusal)
	failure.report(shared, t.Context(), grantedTokenID, refusal)
	type outcome struct {
		Code    codes.Code
		Records []logLine
	}
	want := outcome{
		Code: codes.Internal,
		Records: []logLine{
			{
				Level:   logtest.LevelError,
				Message: "otlp.export.failed",
			},
		},
	}
	got := outcome{
		Code:    failure.status.Code(),
		Records: logLines(t, logs),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("a refusal past the last reason (-want +got):\n%s", diff)
	}
}

type logLine struct {
	Level   string `json:"level"`
	Message string `json:"msg"`
}

func logLines(t *testing.T, logs *bytes.Buffer) []logLine {
	t.Helper()
	var lines []logLine
	decoder := json.NewDecoder(logs)
	for decoder.More() {
		var line logLine
		if err := decoder.Decode(&line); err != nil {
			t.Fatalf("decode a log line: %v", err)
		}
		lines = append(lines, line)
	}
	return lines
}

func TestARefusalWithoutItsDetailsIsLoggedAsAnInternalFailure(t *testing.T) {
	logs := &bytes.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	shared := newEvents(DefaultOptions(slog.New(slog.NewJSONHandler(logs, nil)), clock))
	shared.admissionRejected(t.Context(), grantedTokenID, admission.ErrShareExceeded)
	want := []logLine{
		{
			Level:   logtest.LevelError,
			Message: "otlp.export.failed",
		},
	}
	if diff := cmp.Diff(want, logLines(t, logs)); diff != "" {
		t.Errorf("a share sentinel without its rejection details (-want +got):\n%s", diff)
	}
}
