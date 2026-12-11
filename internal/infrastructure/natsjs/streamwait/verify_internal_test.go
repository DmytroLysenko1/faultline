package streamwait

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	silentInfo = `INFO {"server_id":"silent","version":"2.12.0","proto":1,"headers":true,"max_payload":1048576}` + "\r\n"
	silentPong = "PONG\r\n"
	silentPing = "PING"
)

type silentDialer struct {
	server chan net.Conn
}

func (d silentDialer) Dial(string, string) (net.Conn, error) {
	client, server := net.Pipe()
	d.server <- server
	return client, nil
}

func serveSilently(t *testing.T, conn net.Conn) {
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the silent server: %v", err)
		}
	}()
	if _, err := conn.Write([]byte(silentInfo)); err != nil {
		return
	}
	lines := bufio.NewScanner(conn)
	for lines.Scan() {
		if !strings.HasPrefix(lines.Text(), silentPing) {
			continue
		}
		if _, err := conn.Write([]byte(silentPong)); err != nil {
			return
		}
	}
}

func silentConn(t *testing.T, served *sync.WaitGroup) *natsjs.Conn {
	t.Helper()
	dialer := silentDialer{
		server: make(chan net.Conn, 1),
	}
	served.Go(func() {
		serveSilently(t, <-dialer.server)
	})
	client, err := nats.Connect("nats://127.0.0.1:4222", nats.SetCustomDialer(dialer), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	return &natsjs.Conn{
		Control: &natsjs.Link{
			NATS: client,
		},
	}
}

func TestVerifyGivesUpOnASilentServerExactlyAtItsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var served sync.WaitGroup
		conn := silentConn(t, &served)
		began := time.Now()

		_, err := Verify(t.Context(), conn, rightstest.Topology())

		elapsed := time.Since(began)
		conn.Control.NATS.Close()
		served.Wait()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Verify = %v, want %v", err, context.DeadlineExceeded)
		}
		difftest.Assert(t, "time spent on a silent server", 2*time.Second, elapsed)
	})
}
