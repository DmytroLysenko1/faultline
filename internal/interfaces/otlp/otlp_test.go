package otlp_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
)

type heapOf struct {
	All      int64
	Ingester int64
}

func TestHTTPConnectionsHeapBytes(t *testing.T) {
	want := heapOf{
		All:      1_214_480,
		Ingester: 19_431_680,
	}
	got := heapOf{
		All:      otlp.HTTPConnectionsHeapBytes(4),
		Ingester: otlp.HTTPConnectionsHeapBytes(64),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("heap of the http connections (-want +got):\n%s", diff)
	}
}

func TestConnectionsHeapBytes(t *testing.T) {
	want := heapOf{
		All:      21_299_200,
		Ingester: 152_043_520,
	}
	got := heapOf{
		All:      otlp.ConnectionsHeapBytes(4),
		Ingester: otlp.ConnectionsHeapBytes(64),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("heap of the grpc connections (-want +got):\n%s", diff)
	}
}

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
	assertAscending(t, keepalive.MaxConnectionIdle, keepalive.MaxConnectionAge)
	assertAscending(t, otlp.ConnectionTimeout, otlp.StopGrace)
}
