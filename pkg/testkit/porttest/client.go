package porttest

import (
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const peerClosesWithin = 10 * time.Second

func Dial(tb testing.TB, address string) net.Conn {
	tb.Helper()
	var dialer net.Dialer
	conn, err := dialer.DialContext(tb.Context(), Network, address)
	if err != nil {
		tb.Fatalf("dial %s: %v", address, err)
	}
	tb.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			tb.Errorf("close the connection to %s: %v", address, err)
		}
	})
	return conn
}

func ClosedByThePeer(tb testing.TB, conn net.Conn) bool {
	tb.Helper()
	if err := conn.SetReadDeadline(clock.System{}.Now().Add(peerClosesWithin)); err != nil {
		tb.Fatalf("deadline: %v", err)
	}
	_, err := io.Copy(io.Discard, conn)
	return err == nil
}

func Status(tb testing.TB, client *http.Client, address, path string) int {
	tb.Helper()
	request, err := http.NewRequestWithContext(tb.Context(), http.MethodGet, "http://"+address+path, http.NoBody)
	if err != nil {
		tb.Fatalf("request: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		tb.Logf("GET %s: %v", path, err)
		return 0
	}
	if err := response.Body.Close(); err != nil {
		tb.Errorf("close body: %v", err)
	}
	return response.StatusCode
}
