package porttest

import (
	"errors"
	"net"
	"net/netip"
	"testing"
)

const (
	Network  = "tcp"
	Loopback = "127.0.0.1:0"
)

func Occupy(t *testing.T) string {
	t.Helper()
	var config net.ListenConfig
	busy, err := config.Listen(t.Context(), Network, Loopback)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() {
		if err := busy.Close(); err != nil {
			t.Errorf("close busy listener: %v", err)
		}
	})
	return busy.Addr().String()
}

func Free(t testing.TB) string {
	t.Helper()
	var config net.ListenConfig
	probe, err := config.Listen(t.Context(), Network, Loopback)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	address := probe.Addr().String()
	if err := probe.Close(); err != nil {
		t.Fatalf("close probe: %v", err)
	}
	return address
}

func FreePort(t testing.TB) int {
	t.Helper()
	return int(netip.MustParseAddrPort(Free(t)).Port())
}

func AssertFree(t *testing.T, address, busy string) {
	t.Helper()
	if address == busy {
		return
	}
	var config net.ListenConfig
	reopened, err := config.Listen(t.Context(), Network, address)
	if err != nil {
		t.Fatalf("address %s still held after a failed start: %v", address, err)
	}
	if err := reopened.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("close reopened: %v", err)
	}
}
