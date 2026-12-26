package natsjstest

import (
	"bufio"
	"errors"
	"io"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	silentInfo = `INFO {"server_id":"silent","version":"2.12.0","proto":1,"headers":true,"max_payload":1048576}` + "\r\n"
	silentPong = "PONG\r\n"
	silentPing = "PING"
	silentPub  = "PUB "
	lineEnd    = '\n'
)

const (
	noReconnectBuffer = -1
	reconnectForever  = -1
)

const (
	collectionsToEmptyAPool = 2
	yearOfSynctest          = 2025
)

var errSilentServerGone = errors.New("the silent server is gone")

type SilentServer struct {
	NATS   *nats.Conn
	conn   net.Conn
	dialed atomic.Bool
	served sync.WaitGroup

	mu    sync.Mutex
	heard []string
}

func ConnectSilent(tb testing.TB, options ...nats.Option) *SilentServer {
	tb.Helper()
	KeepPooledTimersInTheirBubble(tb)
	silent := &SilentServer{}
	defaults := []nats.Option{
		nats.ReconnectBufSize(noReconnectBuffer),
		nats.MaxReconnects(reconnectForever),
	}
	dialer := nats.SetCustomDialer(silentDialer{
		tb:     tb,
		silent: silent,
	})
	client, err := nats.Connect(natsScheme+porttest.Refused, append(slices.Concat(defaults, options), dialer)...)
	if err != nil {
		tb.Fatalf("connect to the silent server: %v", err)
	}
	silent.NATS = client
	tb.Cleanup(func() {
		client.Close()
		silent.served.Wait()
	})
	return silent
}

func KeepPooledTimersInTheirBubble(tb testing.TB) {
	tb.Helper()
	if !insideABubble() {
		return
	}
	dropPooledTimers()
	tb.Cleanup(func() {
		synctest.Wait()
		dropPooledTimers()
	})
}

func insideABubble() bool {
	return time.Now().Year() < yearOfSynctest
}

func dropPooledTimers() {
	for range collectionsToEmptyAPool {
		runtime.GC()
	}
}

func (s *SilentServer) Leave(tb testing.TB) {
	tb.Helper()
	CloseQuietly(tb, s.conn)
	s.served.Wait()
}

func (s *SilentServer) Requests(subjectPrefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	requests := 0
	for _, line := range s.heard {
		if strings.HasPrefix(line, silentPub+subjectPrefix) {
			requests++
		}
	}
	return requests
}

func (s *SilentServer) hear(line string) {
	if !strings.HasPrefix(line, silentPub) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heard = append(s.heard, line)
}

type silentDialer struct {
	tb     testing.TB
	silent *SilentServer
}

func (d silentDialer) Dial(string, string) (net.Conn, error) {
	if !d.silent.dialed.CompareAndSwap(false, true) {
		return nil, errSilentServerGone
	}
	client, server := net.Pipe()
	d.silent.conn = server
	d.silent.served.Go(func() {
		defer CloseQuietly(d.tb, server)
		d.silent.answerOnlyPings(server)
	})
	return client, nil
}

func (s *SilentServer) answerOnlyPings(conn net.Conn) {
	sent := Greet(conn)
	var gone error
	for gone == nil {
		gone = s.answerNext(conn, sent)
	}
}

func (s *SilentServer) answerNext(conn net.Conn, sent *bufio.Reader) error {
	line, err := sent.ReadString(lineEnd)
	if err != nil {
		return err
	}
	s.hear(line)
	_, err = answerPing(conn, line)
	return err
}

func Greet(server net.Conn) *bufio.Reader {
	lines := bufio.NewReader(server)
	_, gone := io.WriteString(server, silentInfo)
	greeted := false
	for gone == nil && !greeted {
		var line string
		line, gone = lines.ReadString(lineEnd)
		if gone == nil {
			greeted, gone = answerPing(server, line)
		}
	}
	return lines
}

func answerPing(conn net.Conn, line string) (bool, error) {
	if !strings.HasPrefix(line, silentPing) {
		return false, nil
	}
	_, err := io.WriteString(conn, silentPong)
	return true, err
}
