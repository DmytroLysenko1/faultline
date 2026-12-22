package decodelimit_test

import (
	"errors"
	"math"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const (
	growthGarbage    = 5
	decodeErrorBytes = 1 << 10
	meterAttempts    = 3
)

func allocatedByPdata(wire []byte, allowed int64) int64 {
	least := int64(math.MaxInt64)
	for range meterAttempts {
		allocated, _ := decodedBytes(wire, heaptest.Allocated)
		least = min(least, allocated)
		if least <= allowed {
			return least
		}
	}
	return least
}

func groupForms() [][]byte {
	bomb := inScopeSpans(repeat(message(2, nil), maxChargeBytes/emptyMessage))
	return [][]byte{
		otlptest.HiddenInGroup(bomb),
		inSpan(otlptest.HiddenInGroup(repeat(message(9, nil), maxChargeBytes/emptyMessage))),
		inArrayValue(otlptest.HiddenInGroup(repeat(message(1, message(7, nil)), maxChargeBytes/(2*emptyMessage)))),
		otlptest.WireGroup(1, bomb),
		otlptest.WireGroup(1, nil),
	}
}

func FuzzWeighNeverPanics(f *testing.F) {
	for _, line := range otlptest.DemoLines(f) {
		f.Add(otlptest.Encode(f, line))
	}
	for _, hostile := range hostileRequests() {
		f.Add(hostile[:min(len(hostile), maxChargeBytes)])
	}
	f.Add(nestedArrays(realDepth + 1))
	for _, group := range groupForms() {
		f.Add(group)
	}
	f.Fuzz(func(t *testing.T, wire []byte) {
		weight, err := production().Weigh(wire)
		known := errors.Is(err, decodelimit.ErrTooHeavy) ||
			errors.Is(err, decodelimit.ErrTooDeep) ||
			errors.Is(err, decodelimit.ErrMalformed)
		if err != nil && !known {
			t.Fatalf("Weigh returned an unclassified error %v", err)
		}
		if weight < 0 {
			t.Fatalf("Weigh returned a negative weight %d", weight)
		}
		if err != nil {
			return
		}
		allowed := growthGarbage*weight + decodeErrorBytes
		if allocated := allocatedByPdata(wire, allowed); allocated > allowed {
			t.Fatalf("pdata allocated %d bytes for a request of weight %d, want at most %d", allocated, weight, allowed)
		}
	})
}
