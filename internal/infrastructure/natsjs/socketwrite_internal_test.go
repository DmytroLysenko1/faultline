package natsjs

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	fullSubject    = "full.write"
	queuedWrites   = 8
	queuedBytes    = 100 << 10
	takenBytes     = 32 << 10
	fullConnWithin = 2 * time.Second
	cutLogged      = "write to the nats socket: write pipe: i/o timeout"
)

var errCloseBroken = errors.New("the descriptor is broken")

type fullNetwork struct {
	dialer net.Dialer
	last   atomic.Pointer[fullConn]
	cuts   atomic.Int64
}

func (n *fullNetwork) LookupHost(_ context.Context, host string) ([]string, error) {
	return []string{host}, nil
}

func (n *fullNetwork) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := n.dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	unread, far := net.Pipe()
	dialed := &fullConn{
		Conn:   conn,
		unread: unread,
		far:    far,
		cuts:   &n.cuts,
	}
	n.last.Store(dialed)
	return dialed, nil
}

type fullConn struct {
	net.Conn
	unread net.Conn
	far    net.Conn
	full   atomic.Bool
	cuts   *atomic.Int64
}

func (c *fullConn) SetWriteDeadline(at time.Time) error {
	return errors.Join(c.unread.SetWriteDeadline(at), c.Conn.SetWriteDeadline(at))
}

func (c *fullConn) Write(data []byte) (int, error) {
	if !c.full.Load() || len(data) == 0 {
		return c.Conn.Write(data)
	}
	written, err := c.unread.Write(data)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		c.cuts.Add(1)
	}
	return written, err
}

func (c *fullConn) Close() error {
	return errors.Join(c.unread.Close(), c.far.Close(), c.Conn.Close())
}

type fullLink struct {
	*Link

	cuts *atomic.Int64
	far  net.Conn
}

func linkOverAFullSocket(t *testing.T, options *settled, url string) fullLink {
	t.Helper()
	network := &fullNetwork{}
	options.URLs = []string{url}
	options.ConnectTimeout = fullConnWithin
	options.Network = network
	link, err := connect(t.Context(), options, rolePublish)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(link.NATS.Close)
	full := network.last.Load()
	full.full.Store(true)
	return fullLink{
		Link: link,
		cuts: &network.cuts,
		far:  full.far,
	}
}

func quietOptions() *settled {
	return &settled{
		logger: slog.New(slog.DiscardHandler),
		ConnOptions: ConnOptions{
			Name:  "full-socket",
			Clock: wallclock.System{},
		},
	}
}

func publishQueued(link fullLink) []error {
	failures := make([]error, queuedWrites)
	var writers sync.WaitGroup
	for index := range failures {
		writers.Go(func() {
			failures[index] = link.NATS.Publish(fullSubject, make([]byte, queuedBytes))
		})
	}
	writers.Wait()
	return failures
}

func reasonsOf(failures []error) []Reason {
	return lo.Map(failures, func(failure error, _ int) Reason {
		return Classify(failure).Reason
	})
}

func takeFirst(t *testing.T, link fullLink, taken int64) {
	t.Helper()
	var reader sync.WaitGroup
	t.Cleanup(reader.Wait)
	reader.Go(func() {
		if _, err := io.CopyN(io.Discard, link.far, taken); err != nil {
			t.Errorf("take the first %d bytes: %v", taken, err)
		}
	})
}

func TestEightWritesIntoAFullSocketEndWithOneCut(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, porttest.LoopbackHost, x509.ExtKeyUsageServerAuth)
	serveTLS := natsjstest.ServeTLS(t, authority, issued, false)
	servePlain := func(*server.Options) {}
	tests := []struct {
		name  string
		args  func(options *server.Options)
		ca    string
		taken int64
	}{
		{
			name: "plain",
			args: servePlain,
		},
		{
			name:  "plain when the server took a part of the first write",
			args:  servePlain,
			taken: takenBytes,
		},
		{
			name: "over TLS",
			args: serveTLS,
			ca:   authority.CAFile,
		},
		{
			name:  "over TLS when the server took a part of the first write",
			args:  serveTLS,
			ca:    authority.CAFile,
			taken: takenBytes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			options := quietOptions()
			options.TLSCAFile = tt.ca
			options.logger = logtest.Logger(logs)
			link := linkOverAFullSocket(t, options, natsjstest.Start(t, 1, tt.args).URLs()[0])
			takeFirst(t, link, tt.taken)

			failures := publishQueued(link)

			lost := slices.Repeat([]Reason{ReasonDisconnected}, queuedWrites)
			difftest.Assert(t, "reasons of the queued writes", lost, reasonsOf(failures))
			difftest.Assert(t, "writes ended by the deadline", int64(1), link.cuts.Load())
			waittest.Eventually(t, "the link loses the full connection", func() bool {
				return len(logs.All(t, "nats.disconnected")) == 1
			})
			difftest.Assert(t, "logged causes", []any{cutLogged}, logtest.Values(logs.All(t, "nats.disconnected"), "error"))
		})
	}
}

func TestAPublishWorksAfterAFullSocketWasCut(t *testing.T) {
	cluster := natsjstest.Start(t, 1)
	reader := natsjstest.JetStream(t, cluster.URLs()[0]).Conn()
	received, err := reader.SubscribeSync(fullSubject)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := reader.Flush(); err != nil {
		t.Fatalf("flush the subscription: %v", err)
	}
	link := linkOverAFullSocket(t, quietOptions(), cluster.URLs()[0])
	publishQueued(link)
	waittest.Eventually(t, "the link comes back", func() bool {
		return link.Reconnects.Load() == 1
	})

	if err := link.NATS.Publish(fullSubject, []byte("after the cut")); err != nil {
		t.Fatalf("publish on the returned connection: %v", err)
	}

	got, err := received.NextMsg(waittest.Within)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if diff := cmp.Diff("after the cut", string(got.Data)); diff != "" {
		t.Errorf("first message received (-want +got):\n%s", diff)
	}
}

func TestARoleClosesItsLinksAfterAFullSocketWasCut(t *testing.T) {
	url := natsjstest.Start(t, 1).URLs()[0]
	publish := linkOverAFullSocket(t, quietOptions(), url)
	conn := &Conn{
		Publish: publish.Link,
		Feed:    linkOverAFullSocket(t, quietOptions(), url).Link,
		Control: linkOverAFullSocket(t, quietOptions(), url).Link,
	}
	publishQueued(publish)

	if err := conn.Close(t.Context()); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close = %v, want nil: the role would exit with code 1", err)
	}

	for _, link := range conn.Links() {
		waittest.Eventually(t, "the link closes", func() bool {
			return isClosed(link)
		})
	}
	difftest.Assert(t, "writes ended by the deadline, one before the stop and none in it", int64(1), publish.cuts.Load())
}

func isClosed(link *Link) bool {
	select {
	case <-link.Closed:
		return true
	default:
		return false
	}
}

type brokenConn struct {
	net.Conn
	arrived  string
	readErr  error
	writeErr error
	closeErr error
	closes   int
}

func (c *brokenConn) Read(data []byte) (int, error) {
	return copy(data, c.arrived), c.readErr
}

func (c *brokenConn) Write([]byte) (int, error) {
	return 0, c.writeErr
}

func (c *brokenConn) Close() error {
	c.closes++
	return c.closeErr
}

func TestAFailedWriteClosesItsConnection(t *testing.T) {
	tests := []struct {
		name string
		args brokenConn
		want string
	}{
		{
			name: "a write past its deadline",
			args: brokenConn{
				writeErr: os.ErrDeadlineExceeded,
			},
			want: "write to the nats socket: i/o timeout",
		},
		{
			name: "a write into a connection already closed",
			args: brokenConn{
				writeErr: net.ErrClosed,
				closeErr: net.ErrClosed,
			},
			want: "write to the nats socket: use of closed network connection",
		},
		{
			name: "a connection that cannot be closed",
			args: brokenConn{
				writeErr: os.ErrDeadlineExceeded,
				closeErr: errCloseBroken,
			},
			want: "write to the nats socket: i/o timeout\nthe descriptor is broken",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broken := tt.args
			conn := &cutConn{
				Conn: &broken,
			}

			_, err := conn.Write([]byte("data"))

			if !errors.Is(err, tt.args.writeErr) || err.Error() != tt.want {
				t.Errorf("Write = %v, want %q", err, tt.want)
			}
			if broken.closes != 1 {
				t.Errorf("closed %d times, want once", broken.closes)
			}
		})
	}
}

func TestAReadIsAnsweredByItsConnectionUntilAWriteWasCut(t *testing.T) {
	tests := []struct {
		name    string
		args    brokenConn
		cut     bool
		want    string
		wantErr error
	}{
		{
			name: "no write was cut and the server leaves",
			args: brokenConn{
				readErr: io.EOF,
			},
			wantErr: io.EOF,
		},
		{
			name: "a write was cut and the read ends with the closed socket",
			args: brokenConn{
				readErr:  net.ErrClosed,
				writeErr: os.ErrDeadlineExceeded,
			},
			cut:     true,
			wantErr: errSocketWrite,
		},
		{
			name: "a write was cut after the last words of the server arrived",
			args: brokenConn{
				arrived:  "-ERR",
				writeErr: os.ErrDeadlineExceeded,
			},
			cut:  true,
			want: "-ERR",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := &cutConn{
				Conn: &tt.args,
			}
			if tt.cut {
				if _, err := conn.Write([]byte("data")); !errors.Is(err, errSocketWrite) {
					t.Fatalf("Write = %v, want a cut", err)
				}
			}
			data := make([]byte, takenBytes)

			read, err := conn.Read(data)

			if !errors.Is(err, tt.wantErr) || string(data[:read]) != tt.want {
				t.Errorf("Read = %q, %v, want %q and %v", data[:read], err, tt.want, tt.wantErr)
			}
		})
	}
}
