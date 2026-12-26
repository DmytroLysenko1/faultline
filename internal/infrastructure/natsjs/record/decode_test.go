package record_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
)

const laterSpanID = 9

func rawOfSpans(texts []string, spans ...rawSpan) rawRecord {
	raw := validRaw()
	raw.strings = texts
	raw.spans = spans
	raw.weight = uint32(len(spans)*int(weightOf([]span.Span{{}})) + len(strings.Join(texts, "")))
	return raw
}

func laterSpan(change func(*rawSpan)) rawSpan {
	later := validRaw().spans[0]
	later.id = spanIDOf(laterSpanID)
	change(&later)
	return later
}

func TestALaterSpanIsRefusedThoughItsStringsWereAlreadyRead(t *testing.T) {
	const (
		shop, checkout, cart, added = 0, 1, 2, 3

		tabbedCart = "GET /api/\tcart"
		wrongPair  = "journal record corrupt: invalid operation: protocol "
	)
	names := []string{"shop", "checkout", "GET /api/cart"}
	longest := strings.Repeat("o", operation.MaxNameBytes)
	tests := []struct {
		name      string
		strings   []string
		first     func(*rawSpan)
		later     func(*rawSpan)
		wantCause error
		want      string
	}{
		{
			name:      "a known operation name without a protocol",
			strings:   names,
			later:     func(s *rawSpan) { s.protocol = 0 },
			wantCause: operation.ErrInvalidOperation,
			want:      wrongPair + `0 with name "GET /api/cart"`,
		},
		{
			name:      "a known operation name with an unknown protocol",
			strings:   names,
			later:     func(s *rawSpan) { s.protocol = 4 },
			wantCause: operation.ErrInvalidOperation,
			want:      wrongPair + "4",
		},
		{
			name:      "a known operation name with a protocol 8 above its own",
			strings:   names,
			later:     func(s *rawSpan) { s.protocol = 9 },
			wantCause: operation.ErrInvalidOperation,
			want:      wrongPair + "9",
		},
		{
			name:      "a known empty operation name with a protocol",
			strings:   []string{"shop", "checkout", ""},
			first:     func(s *rawSpan) { s.protocol = 0 },
			later:     func(*rawSpan) {},
			wantCause: operation.ErrInvalidOperation,
			want:      wrongPair + `1 with name ""`,
		},
		{
			name:      "an operation name too long for a service",
			strings:   []string{"shop", "checkout", longest},
			later:     func(s *rawSpan) { s.indexes[1] = cart },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.name: 256 bytes > 255",
		},
		{
			name:      "an operation name too long for a namespace",
			strings:   []string{"shop", "checkout", longest},
			later:     func(s *rawSpan) { s.indexes[0] = cart },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.namespace: 256 bytes > 255",
		},
		{
			name:      "an operation name with a control character as a service",
			strings:   []string{"shop", "checkout", tabbedCart},
			later:     func(s *rawSpan) { s.indexes[1] = cart },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.name: control character",
		},
		{
			name:      "an operation name with a control character as a namespace",
			strings:   []string{"shop", "checkout", tabbedCart},
			later:     func(s *rawSpan) { s.indexes[0] = cart },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.namespace: control character",
		},
		{
			name:      "an empty namespace as a service",
			strings:   []string{"", "checkout", "GET /api/cart"},
			later:     func(s *rawSpan) { s.indexes[1] = shop },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.name: missing",
		},
		{
			name:      "an empty namespace as an operation name",
			strings:   []string{"", "checkout", "GET /api/cart"},
			later:     func(s *rawSpan) { s.indexes[2] = shop },
			wantCause: operation.ErrInvalidOperation,
			want:      wrongPair + `1 with name ""`,
		},
		{
			name:      "a service named like the overflow series as an operation",
			strings:   []string{"shop", operation.OverflowName, "GET /api/cart"},
			later:     func(s *rawSpan) { s.indexes[2] = checkout },
			wantCause: operation.ErrInvalidOperation,
			want:      `journal record corrupt: invalid operation: "__overflow__" is reserved for the overflow series`,
		},
		{
			name:      "a namespace named like the overflow series as an operation",
			strings:   []string{operation.OverflowName, "checkout", "GET /api/cart"},
			later:     func(s *rawSpan) { s.indexes[2] = shop },
			wantCause: operation.ErrInvalidOperation,
			want:      `journal record corrupt: invalid operation: "__overflow__" is reserved for the overflow series`,
		},
		{
			name:      "a bad operation name first used by the later span",
			strings:   append(slices.Clone(names), "\xff\xfe"),
			later:     func(s *rawSpan) { s.indexes[2] = added },
			wantCause: operation.ErrInvalidOperation,
			want:      "journal record corrupt: invalid operation: name is not valid UTF-8 of at most 256 bytes",
		},
		{
			name:      "a bad service first used by the later span",
			strings:   append(slices.Clone(names), "\xff\xfe"),
			later:     func(s *rawSpan) { s.indexes[1] = added },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.name: invalid UTF-8",
		},
		{
			name:      "a bad namespace first used by the later span",
			strings:   append(slices.Clone(names), "\xff\xfe"),
			later:     func(s *rawSpan) { s.indexes[0] = added },
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.namespace: invalid UTF-8",
		},
		{
			name:      "a zero trace id",
			strings:   names,
			later:     func(s *rawSpan) { s.trace = ids.TraceID{} },
			wantCause: record.ErrCorrupt,
			want:      "journal record corrupt: zero trace or span id",
		},
		{
			name:      "a zero span id",
			strings:   names,
			later:     func(s *rawSpan) { s.id = ids.SpanID{} },
			wantCause: record.ErrCorrupt,
			want:      "journal record corrupt: zero trace or span id",
		},
		{
			name:    "a zero parent",
			strings: names,
			later: func(s *rawSpan) {
				s.flags |= 1
				s.parent = make([]byte, ids.SpanIDBytes)
			},
			wantCause: record.ErrCorrupt,
			want:      "journal record corrupt: parent flag with a zero parent id",
		},
		{
			name:      "an unknown span kind",
			strings:   names,
			later:     func(s *rawSpan) { s.kind = 6 },
			wantCause: record.ErrCorrupt,
			want:      "journal record corrupt: unknown span kind",
		},
		{
			name:    "a wrong protocol and an unknown kind names the kind",
			strings: names,
			later: func(s *rawSpan) {
				s.kind = 6
				s.protocol = 0
			},
			wantCause: record.ErrCorrupt,
			want:      "journal record corrupt: unknown span kind",
		},
		{
			name:    "a wrong protocol and a bad service names the service",
			strings: append(slices.Clone(names), "\xff\xfe"),
			later: func(s *rawSpan) {
				s.indexes[1] = added
				s.protocol = 0
			},
			wantCause: resource.ErrInvalid,
			want:      "journal record corrupt: invalid resource: service.name: invalid UTF-8",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first := validRaw().spans[0]
			if tt.first != nil {
				tt.first(&first)
			}
			alone := rawOfSpans(tt.strings[:len(names)], first)
			if _, err := readRecord(alone.bytes(), noWeightLimit); err != nil {
				t.Fatalf("the first span alone is refused: %v", err)
			}
			raw := rawOfSpans(tt.strings, first, laterSpan(tt.later))

			spans, err := readRecord(raw.bytes(), noWeightLimit)

			if spans != nil || !errors.Is(err, record.ErrCorrupt) || !errors.Is(err, tt.wantCause) {
				t.Fatalf("Decode = %d spans, %v; want none, ErrCorrupt and %v", len(spans), err, tt.wantCause)
			}
			if refused, ok := errors.AsType[*record.CorruptError](err); !ok || refused.Reason != record.CorruptBody {
				t.Errorf("err = %#v, want a CorruptError of the body", err)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("another refusal (-want +got):\n%s", diff)
			}
		})
	}
}

func TestOneStringServesEveryRoleItIsValidIn(t *testing.T) {
	const shared = "checkout"
	protocols := []operation.Protocol{
		operation.ProtocolHTTP,
		operation.ProtocolGRPC,
		operation.ProtocolRPC,
		operation.ProtocolHTTP,
	}
	want := make([]span.Span, 0, 2*len(protocols))
	for i, protocol := range protocols {
		named := fullSpan(uint64(i + 1))
		named.Service.Namespace = shared
		named.Service.Name = shared
		named.Operation = operation.Operation{
			Protocol: protocol,
			Name:     shared,
		}
		unnamed := minimalSpan(uint64(i + 1))
		unnamed.Service.Name = shared
		want = append(want, named, unnamed)
	}
	data, _ := encoded(t, want)

	got, err := readRecord(data, noWeightLimit)
	if err != nil {
		t.Fatalf("a string valid in every role is refused: %v", err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("spans changed (-want +got):\n%s", diff)
	}
}
