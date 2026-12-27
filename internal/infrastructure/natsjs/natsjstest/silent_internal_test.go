package natsjstest

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	unansweredSubject = "unanswered"
	flushesAtOnce     = 64
	flushWait         = time.Second
	neverTimesUp      = time.Hour
)

func TestASilentServerTakesTheLargestPayloadItAdvertisesWithoutAnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := ConnectSilent(t).NATS

		err := client.Publish(unansweredSubject, make([]byte, client.MaxPayload()))

		if err != nil {
			t.Errorf("Publish = %v, want the payload taken", err)
		}
		synctest.Wait()
		difftest.Assert(t, "status after the largest payload", nats.CONNECTED, client.Status())
	})
}

type deafServer struct {
	lines atomic.Int64
}

func (s *deafServer) Dial(string, string) (net.Conn, error) {
	client, server := net.Pipe()
	go s.readWithoutAnAnswer(server)
	return client, nil
}

func (s *deafServer) readWithoutAnAnswer(server net.Conn) {
	lines := Greet(server)
	for {
		if _, _, _, err := readFrame(lines); err != nil {
			return
		}
		s.lines.Add(1)
	}
}

func flushTogether(t *testing.T, wait time.Duration, meanwhile func(client *nats.Conn, server *deafServer)) []error {
	t.Helper()
	server := &deafServer{}
	client, err := nats.Connect(natsScheme+porttest.Refused, nats.SetCustomDialer(server), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect to the deaf server: %v", err)
	}
	defer client.Close()
	failures := make([]error, flushesAtOnce)
	var flushes sync.WaitGroup
	for index := range failures {
		flushes.Go(func() {
			failures[index] = client.FlushTimeout(wait)
		})
	}
	meanwhile(client, server)
	flushes.Wait()
	return failures
}

func leaveTimersInThePool(t *testing.T) {
	t.Helper()
	flushTogether(t, neverTimesUp, func(client *nats.Conn, server *deafServer) {
		waittest.Eventually(t, "every flush waits for its answer", func() bool {
			return server.lines.Load() == flushesAtOnce
		})
		client.Close()
	})
}

func TestABubbleSharesNoPooledTimerWithTheTestsAroundIt(t *testing.T) {
	leaveTimersInThePool(t)
	ended := make(chan struct{})

	go func() {
		defer close(ended)
		synctest.Test(t, func(t *testing.T) {
			KeepPooledTimersInTheirBubble(t)
			started := time.Now()

			failures := flushTogether(t, flushWait, func(*nats.Conn, *deafServer) {})

			difftest.Assert(t, "time the flushes wait", flushWait, time.Since(started))
			for _, failure := range failures {
				if !errors.Is(failure, nats.ErrTimeout) {
					t.Errorf("FlushTimeout = %v, want %v", failure, nats.ErrTimeout)
				}
			}
		})
	}()

	waittest.Eventually(t, "the flushes in the bubble time out", func() bool {
		select {
		case <-ended:
			return true
		default:
			return false
		}
	})
	leaveTimersInThePool(t)
}

func TestASilentServerCountsTheRequestsOfASubjectPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		silent := ConnectSilent(t)
		messages := []*nats.Msg{
			{
				Subject: "purge.a",
			},
			{
				Subject: "purge.with.a.header",
				Header: nats.Header{
					nats.MsgIdHdr: []string{"1"},
				},
			},
			{
				Subject: "read.a",
				Data:    []byte("text\r\nPUB other.inside.a.payload 0\r\n"),
			},
		}
		for _, message := range messages {
			if err := silent.NATS.PublishMsg(message); err != nil {
				t.Fatalf("PublishMsg %s: %v", message.Subject, err)
			}
		}

		synctest.Wait()

		difftest.Assert(t, "purge, read, other", []int{2, 1, 0}, []int{
			silent.Requests("purge."),
			silent.Requests("read."),
			silent.Requests("other."),
		})
	})
}
