package porttest

import (
	"crypto/rand"
	"errors"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"syscall"
	"testing"
)

const (
	Network         = "tcp"
	Loopback        = "127.0.0.1:0"
	LoopbackHost    = "127.0.0.1"
	FirstHandedPort = 20000
	HandedPorts     = 10000
	pickAttempts    = 64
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
	for range pickAttempts {
		address := net.JoinHostPort(LoopbackHost, strconv.FormatInt(FirstHandedPort+randomOffset(t), 10))
		if listenable(t, address) {
			return address
		}
	}
	t.Fatalf("no free port among %d picks from %d on", pickAttempts, FirstHandedPort)
	return ""
}

func randomOffset(t testing.TB) int64 {
	t.Helper()
	offset, err := rand.Int(rand.Reader, big.NewInt(HandedPorts))
	if err != nil {
		t.Fatalf("pick a port: %v", err)
	}
	return offset.Int64()
}

func listenable(t testing.TB, address string) bool {
	t.Helper()
	var config net.ListenConfig
	probe, err := config.Listen(t.Context(), Network, address)
	if errors.Is(err, syscall.EADDRINUSE) {
		return false
	}
	if err != nil {
		t.Fatalf("Listen %s: %v", address, err)
	}
	if err := probe.Close(); err != nil {
		t.Fatalf("close probe: %v", err)
	}
	return true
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
