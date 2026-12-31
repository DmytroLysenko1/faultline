package otlp_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const topologyApplyProbeSpans = 148_470

func TestTheAllRoleKeepsFourConnectionsPerPort(t *testing.T) {
	if otlp.DefaultAllMaxConnections != 4 {
		t.Errorf("DefaultAllMaxConnections = %d, want 4", otlp.DefaultAllMaxConnections)
	}
}

func TestStopGraceIsTheHandshakeTimeoutAndHalfASecond(t *testing.T) {
	if otlp.StopGrace != 3500*time.Millisecond {
		t.Errorf("StopGrace = %s, want 3.5s", otlp.StopGrace)
	}
}

func TestAConnectionAtItsAgeLimitWaitsForOneSlotAndOnePublish(t *testing.T) {
	if grace := otlp.DefaultOptions(nil, nil).Keepalive.MaxConnectionAgeGrace; grace != 18*time.Second {
		t.Errorf("MaxConnectionAgeGrace = %s, want 18s", grace)
	}
}

func assertAscending(t *testing.T, timers ...time.Duration) {
	t.Helper()
	if !slices.IsSorted(timers) || len(slices.Compact(slices.Clone(timers))) != len(timers) {
		t.Errorf("timers %s, want each longer than the one before", timers)
	}
}

func TestTheActiveWindowLiesBetweenWriteAndIdle(t *testing.T) {
	keepalive := otlp.DefaultOptions(nil, nil).Keepalive
	assertAscending(t, otlp.ConnectionTimeout, otlp.ActiveTokenWindow, keepalive.MaxConnectionIdle)
}

func TestTheTokenTimersKeepTheirOrder(t *testing.T) {
	keepalive := otlp.DefaultOptions(nil, nil).Keepalive
	assertAscending(t, otlp.RetryDelay, otlp.AuthRetryDelay, otlp.ClientRetryGapMax)
	assertAscending(t, otlp.SlotHoldLimit, keepalive.MaxConnectionAgeGrace, keepalive.MaxConnectionIdle, keepalive.MaxConnectionAge)
	assertAscending(t, otlp.ConnectionTimeout, otlp.StopGrace)
}

func TestTheLargestTestRequestIsTheReceiveLimit(t *testing.T) {
	if otlptest.MaxRequestBytes != otlp.MaxRecvMsgBytes {
		t.Errorf("otlptest.MaxRequestBytes = %d, the receiver takes %d", otlptest.MaxRequestBytes, otlp.MaxRecvMsgBytes)
	}
}

func TestNoAcceptedRequestCarriesMoreThanMaxSpansPerRequest(t *testing.T) {
	weigher := decodelimit.NewWeigher(decodelimit.Limits{
		MaxDecodedBytes: otlp.MaxDecodedBytes,
		MaxNestingDepth: otlp.MaxNestingDepth,
	})
	wire := otlptest.Encode(t, otlptest.EmptySpans(otlp.MaxSpansPerRequest+1))
	if _, err := weigher.Weigh(wire); !errors.Is(err, decodelimit.ErrTooHeavy) {
		t.Errorf("request of MaxSpansPerRequest+1 empty spans weighed with %v, want ErrTooHeavy", err)
	}
}

func TestTheTopologyApplyProbeUsesTheLargestRequest(t *testing.T) {
	if otlp.MaxSpansPerRequest != topologyApplyProbeSpans {
		t.Errorf("MaxSpansPerRequest = %d, the topology Apply probe uses %d", otlp.MaxSpansPerRequest, topologyApplyProbeSpans)
	}
}
