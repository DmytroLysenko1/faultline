package record

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
)

func TestAPooledBufferKeepsNoTextOfTheLastBatch(t *testing.T) {
	encoder := new(Encoder)
	work := encoder.borrow()
	_, err := work.encode(Header{
		Version: Version,
		Kind:    KindBatch,
		Tenant:  "tenant-a",
	}, []span.Span{{
		TraceID: ids.TraceID{1},
		SpanID:  ids.SpanID{1},
		Service: resource.ServiceRef{
			Namespace: "shop",
			Name:      "cart",
		},
		Operation: operation.Operation{
			Protocol: operation.ProtocolHTTP,
			Name:     "GET /api/cart",
		},
	}})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if len(work.strings) != 3 {
		t.Fatalf("the batch left %d strings, want 3", len(work.strings))
	}

	encoder.release(work)

	if len(work.indexOf) != 0 || len(work.strings) != 0 {
		t.Errorf("after the release %d indexed and %d listed strings, want none", len(work.indexOf), len(work.strings))
	}
	for _, kept := range work.strings[:cap(work.strings)] {
		if kept != "" {
			t.Errorf("the pooled buffer still holds %q", kept)
		}
	}
}
