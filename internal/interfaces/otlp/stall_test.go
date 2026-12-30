package otlp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	stallHoldLimit    = 200 * time.Millisecond
	nearHoldLimit     = 600 * time.Millisecond
	nearBodyDelay     = 599 * time.Millisecond
	nearAcceptorWork  = 500 * time.Millisecond
	statusWait        = 5 * time.Second
	stalledBodyBytes  = 10
	firstStreamID     = 1
	secondStreamID    = 3
	statusOK          = "0"
	statusCancelled   = "1"
	grpcStatusHeader  = "grpc-status"
	grpcMessageHeader = "grpc-message"
	hpackTableBytes   = 4096
	bufconnPeerString = "bufconn"
)

type answer struct {
	status  string
	message string
	at      time.Time
}

type stallClient struct {
	conn    net.Conn
	framer  *http2.Framer
	writing sync.Mutex
	lock    sync.Mutex
	answers map[uint32]answer
}

func dialStalling(t *testing.T, listener *otlptest.MemoryListener) *stallClient {
	t.Helper()
	conn, err := listener.DialContext(t.Context())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	client := &stallClient{
		conn:    conn,
		framer:  http2.NewFramer(conn, conn),
		answers: map[uint32]answer{},
	}
	if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
		t.Fatalf("preface: %v", err)
	}
	if err := client.framer.WriteSettings(); err != nil {
		t.Fatalf("settings: %v", err)
	}
	var reading sync.WaitGroup
	reading.Go(client.read)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close: %v", err)
		}
		reading.Wait()
	})
	return client
}

func (c *stallClient) read() {
	decoder := hpack.NewDecoder(hpackTableBytes, nil)
	for {
		frame, err := c.framer.ReadFrame()
		if err != nil {
			return
		}
		c.handle(decoder, frame)
	}
}

func (c *stallClient) handle(decoder *hpack.Decoder, frame http2.Frame) {
	switch typed := frame.(type) {
	case *http2.SettingsFrame:
		if !typed.IsAck() {
			c.write(c.framer.WriteSettingsAck)
		}
	case *http2.PingFrame:
		if !typed.IsAck() {
			c.write(func() error {
				return c.framer.WritePing(true, typed.Data)
			})
		}
	case *http2.HeadersFrame:
		fields, err := decoder.DecodeFull(typed.HeaderBlockFragment())
		if err == nil {
			c.record(typed.StreamID, fields)
		}
	}
}

func (c *stallClient) record(stream uint32, fields []hpack.HeaderField) {
	answered := answer{
		at: time.Now(),
	}
	for _, field := range fields {
		switch field.Name {
		case grpcStatusHeader:
			answered.status = field.Value
		case grpcMessageHeader:
			answered.message = field.Value
		}
	}
	if answered.status == "" {
		return
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	c.answers[stream] = answered
}

func (c *stallClient) write(frame func() error) {
	c.writing.Lock()
	defer c.writing.Unlock()
	if err := frame(); err != nil {
		return
	}
}

func requestHeaders(t *testing.T) []byte {
	t.Helper()
	var block bytes.Buffer
	encoder := hpack.NewEncoder(&block)
	for _, field := range []hpack.HeaderField{
		{
			Name:  ":method",
			Value: "POST",
		},
		{
			Name:  ":scheme",
			Value: "http",
		},
		{
			Name:  ":path",
			Value: exportMethod,
		},
		{
			Name:  ":authority",
			Value: bufconnPeerString,
		},
		{
			Name:  "content-type",
			Value: "application/grpc",
		},
		{
			Name:  "te",
			Value: "trailers",
		},
		{
			Name:  otlptest.AuthorizationHeader,
			Value: otlptest.BearerScheme + otlptest.Token,
		},
	} {
		if err := encoder.WriteField(field); err != nil {
			t.Fatalf("encode %s: %v", field.Name, err)
		}
	}
	return block.Bytes()
}

func (c *stallClient) open(t *testing.T, stream, declared uint32, first []byte) {
	t.Helper()
	prefix := binary.BigEndian.AppendUint32([]byte{0}, declared)
	c.write(func() error {
		return c.framer.WriteHeaders(http2.HeadersFrameParam{
			StreamID:      stream,
			BlockFragment: requestHeaders(t),
			EndHeaders:    true,
		})
	})
	c.write(func() error {
		return c.framer.WriteData(stream, false, append(prefix, first...))
	})
}

func (c *stallClient) finish(stream uint32, rest []byte) {
	c.write(func() error {
		return c.framer.WriteData(stream, true, rest)
	})
}

func (c *stallClient) await(tb testing.TB, stream uint32) answer {
	tb.Helper()
	var found answer
	waittest.EventuallyEvery(tb, "a status on the stream", statusWait, releasePoll, func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		answered, ok := c.answers[stream]
		found = answered
		return ok
	})
	return found
}

type stallServer struct {
	listener *otlptest.MemoryListener
	gate     *admission.Admission
	logs     *logtest.Buffer
}

func serveStalling(t *testing.T, acceptor otlptest.AcceptorFunc, holdLimit time.Duration) stallServer {
	t.Helper()
	logs := &logtest.Buffer{}
	settings := options(logs, clocktest.NewManual(time.Unix(0, 0)))
	settings.SlotHoldLimit = holdLimit
	served := stallServer{
		listener: otlptest.ListenInMemory(bufferBytes),
		gate:     frozenGate(t, otlp.MaxRequestsPerSecond),
		logs:     logs,
	}
	serveGuarded(t, acceptor, otlp.Guards{
		Tap:       otlp.NewTap(otlptest.Admitting(), settings),
		Admission: served.gate,
		GRPC:      unlimited(t, served.listener),
	}, settings)
	return served
}

func TestAStalledBodyLosesItsSlotWithinTheHoldLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		served := serveStalling(t, returning(ingest.AcceptResult{}, nil), stallHoldLimit)
		client := dialStalling(t, served.listener)
		opened := time.Now()
		client.open(t, firstStreamID, stalledBodyBytes, []byte{0})
		stalled := client.await(t, firstStreamID)
		afterStall := settledStats(t, served.gate)
		client.open(t, secondStreamID, 0, nil)
		client.finish(secondStreamID, nil)
		next := client.await(t, secondStreamID)
		type outcome struct {
			Stalled         string
			StalledMessage  string
			StalledFor      time.Duration
			InUseAfterStall int
			Next            string
			Stats           admission.Stats
			TooSlowEvents   []map[string]any
		}
		want := outcome{
			Stalled:        statusCancelled,
			StalledMessage: "context canceled",
			StalledFor:     200 * time.Millisecond,
			Next:           statusOK,
			Stats: admission.Stats{
				ActiveTokens: 1,
				Admitted:     2,
				TooSlow:      1,
			},
			TooSlowEvents: []map[string]any{
				{
					"level":               logtest.LevelWarn,
					"msg":                 eventTooSlow,
					"token_id":            otlptest.TokenID,
					"peer":                bufconnPeerString,
					"suppressed_requests": float64(0),
				},
			},
		}
		got := outcome{
			Stalled:         stalled.status,
			StalledMessage:  stalled.message,
			StalledFor:      stalled.at.Sub(opened),
			InUseAfterStall: afterStall.InUse,
			Next:            next.status,
			Stats:           settledStats(t, served.gate),
			TooSlowEvents:   withoutTime(served.logs.All(t, eventTooSlow)),
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a stalled body, then a prompt one on the same connection (-want +got):\n%s", diff)
		}
	})
}

type slowAcceptor struct {
	lock     sync.Mutex
	accepted int
	doomed   int
}

func (a *slowAcceptor) accept(ctx context.Context, _ ingest.AcceptCommand) (ingest.AcceptResult, error) {
	timer := time.NewTimer(nearAcceptorWork)
	defer timer.Stop()
	select {
	case <-timer.C:
		a.count(&a.accepted)
		return ingest.AcceptResult{}, nil
	case <-ctx.Done():
		a.count(&a.doomed)
		return ingest.AcceptResult{}, ctx.Err()
	}
}

func (a *slowAcceptor) count(counter *int) {
	a.lock.Lock()
	defer a.lock.Unlock()
	*counter++
}

func (a *slowAcceptor) counts() (int, int) {
	a.lock.Lock()
	defer a.lock.Unlock()
	return a.accepted, a.doomed
}

func TestABodyJustBeforeTheHoldLimitIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := &slowAcceptor{}
		served := serveStalling(t, acceptor.accept, nearHoldLimit)
		client := dialStalling(t, served.listener)
		wire, err := requestOf(1).MarshalProto()
		if err != nil {
			t.Fatalf("MarshalProto: %v", err)
		}
		client.open(t, firstStreamID, uint32(len(wire)), wire[:1])
		time.Sleep(nearBodyDelay)
		client.finish(firstStreamID, wire[1:])
		near := client.await(t, firstStreamID)
		accepted, doomed := acceptor.counts()
		type outcome struct {
			Status   string
			Accepted int
			Doomed   int
			Stats    admission.Stats
		}
		want := outcome{
			Status:   statusOK,
			Accepted: 1,
			Stats: admission.Stats{
				ActiveTokens: 1,
				Admitted:     1,
			},
		}
		got := outcome{
			Status:   near.status,
			Accepted: accepted,
			Doomed:   doomed,
			Stats:    settledStats(t, served.gate),
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a body done %s before the hold limit, the acceptor busy %s (-want +got):\n%s",
				nearHoldLimit-nearBodyDelay, nearAcceptorWork, diff)
		}
	})
}
