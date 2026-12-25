package natsjs

import (
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	fullSubject     = "full.write"
	queuedWrites    = 8
	queuedBytes     = 100 << 10
	oneCut          = 2 * time.Second
	beforeSecondCut = 4 * time.Second
	fullConnWithin  = 2 * time.Second
)

var errCloseBroken = errors.New("the descriptor is broken")

type fullDialer struct {
	dialer net.Dialer
	last   atomic.Pointer[fullConn]
}

func (d *fullDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := d.dialer.Dial(network, address)
	if err != nil {
		return nil, err
	}
	unread, far := net.Pipe()
	dialed := &fullConn{
		Conn:   conn,
		unread: unread,
		far:    far,
	}
	d.last.Store(dialed)
	return dialed, nil
}

type fullConn struct {
	net.Conn
	unread net.Conn
	far    net.Conn
	full   atomic.Bool
}

func (c *fullConn) SetWriteDeadline(at time.Time) error {
	return errors.Join(c.unread.SetWriteDeadline(at), c.Conn.SetWriteDeadline(at))
}

func (c *fullConn) Write(data []byte) (int, error) {
	if c.full.Load() && len(data) > 0 {
		return c.unread.Write(data)
	}
	return c.Conn.Write(data)
}

func (c *fullConn) Close() error {
	return errors.Join(c.unread.Close(), c.far.Close(), c.Conn.Close())
}

func linkOverAFullSocket(t *testing.T, options *settled, url string) *Link {
	t.Helper()
	dialer := &fullDialer{}
	link, closed := newLink(rolePublish, "")
	settings := append(baseOptions(options, rolePublish, fullConnWithin), handlers(options, link, closed)...)
	settings = append(settings, nats.SetCustomDialer(cuttingDialer{
		dialer: dialer,
	}))
	nc, err := connectWith(t.Context(), url, settings, closed)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	link.NATS = nc
	dialer.last.Load().full.Store(true)
	return link
}

func quietOptions() *settled {
	return &settled{
		logger: slog.New(slog.DiscardHandler),
		ConnOptions: ConnOptions{
			Name:  "full-socket",
			Clock: clocktest.Fixed{},
		},
	}
}

func publishQueued(link *Link) (int, time.Duration) {
	began := time.Now()
	var accepted atomic.Int64
	var writers sync.WaitGroup
	for range queuedWrites {
		writers.Go(func() {
			if err := link.NATS.Publish(fullSubject, make([]byte, queuedBytes)); err == nil {
				accepted.Add(1)
			}
		})
	}
	writers.Wait()
	return int(accepted.Load()), time.Since(began)
}

func TestEightWritesIntoAFullSocketEndWithOneCut(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, porttest.LoopbackHost, x509.ExtKeyUsageServerAuth)
	tests := []struct {
		name string
		args func(options *server.Options)
		ca   string
	}{
		{
			name: "plain",
			args: func(*server.Options) {},
		},
		{
			name: "over TLS",
			args: natsjstest.ServeTLS(t, authority, issued, false),
			ca:   authority.CAFile,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := quietOptions()
			options.TLSCAFile = tt.ca
			link := linkOverAFullSocket(t, options, natsjstest.Start(t, 1, tt.args).URLs()[0])

			accepted, took := publishQueued(link)

			if accepted != 0 || took < oneCut || took >= beforeSecondCut {
				t.Errorf("%d of %d writes accepted after %v, want none, all ended by the cut at %v",
					accepted, queuedWrites, took, oneCut)
			}
			waittest.Eventually(t, "the link loses the full connection", func() bool {
				return link.Disconnects.Load() == 1
			})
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
	conn := &Conn{
		Publish: linkOverAFullSocket(t, quietOptions(), url),
		Feed:    linkOverAFullSocket(t, quietOptions(), url),
		Control: linkOverAFullSocket(t, quietOptions(), url),
	}
	publishQueued(conn.Publish)

	if err := conn.Close(t.Context()); err != nil {
		t.Errorf("Close = %v, want nil: the role would exit with code 1", err)
	}
}

type brokenConn struct {
	net.Conn
	writeErr error
	closeErr error
	closes   int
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

func TestAllAddressesOfAHostShareOneDialTimeout(t *testing.T) {
	options := nats.GetDefaultOptions()
	for _, set := range socketWriteOptions(3 * time.Second) {
		if err := set(&options); err != nil {
			t.Fatalf("set an option: %v", err)
		}
	}

	cutting, _ := options.CustomDialer.(cuttingDialer)
	dialer, isNet := cutting.dialer.(*net.Dialer)

	if !isNet || dialer.Timeout != 3*time.Second {
		t.Errorf("dialer = %+v, want a net.Dialer that gives up after 3 s", cutting.dialer)
	}
	if !options.SkipHostLookup {
		t.Error("nats.go dials every address of a host by itself, each with the whole timeout")
	}
}
