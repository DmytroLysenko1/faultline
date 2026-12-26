package natsjs

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	namedHost       = "nats.test:4222"
	shortestTimeout = MinConnectTimeout
	farAnswer       = 50 * time.Millisecond
	lateLookup      = 700 * time.Millisecond
	shuffledDials   = 200
	silentTimeout   = 200 * time.Millisecond
)

var errResolverBroken = errors.New("the resolver is broken")

type namedAddresses struct {
	found []string
	err   error
	after time.Duration
}

func (n namedAddresses) LookupHost(ctx context.Context, host string) ([]string, error) {
	if err := answerAfter(ctx, n.after); err != nil {
		return nil, &net.DNSError{
			Err:       err.Error(),
			Name:      host,
			IsTimeout: true,
		}
	}
	return slices.Clone(n.found), n.err
}

type answeringAddresses struct {
	live  []string
	tried []string
}

func (a *answeringAddresses) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	a.tried = append(a.tried, address)
	if !slices.Contains(a.live, address) {
		<-ctx.Done()
		return nil, dialTimedOut(network)
	}
	if err := answerAfter(ctx, farAnswer); err != nil {
		return nil, dialTimedOut(network)
	}
	near, _ := net.Pipe()
	return near, nil
}

func dialTimedOut(network string) error {
	return &net.OpError{
		Op:  opDial,
		Net: network,
		Err: os.ErrDeadlineExceeded,
	}
}

type dialOutcome struct {
	failed  int
	slowest time.Duration
}

type namedNetwork struct {
	namedAddresses
	*answeringAddresses
}

func dialShuffled(ctx context.Context, network namedNetwork) dialOutcome {
	dialer := hostDialer{
		network: network,
		clock:   wallclock.System{},
		timeout: shortestTimeout,
	}
	var outcome dialOutcome
	for range shuffledDials {
		began := time.Now()
		if _, err := dialer.DialContext(ctx, "tcp", namedHost); err != nil {
			outcome.failed++
		}
		outcome.slowest = max(outcome.slowest, time.Since(began))
	}
	return outcome
}

func addressesUpTo(count int) []string {
	return lo.Times(count, func(index int) string {
		return fmt.Sprintf("192.0.2.%d", index+1)
	})
}

func TestAHostIsReachedWhileOneOfItsAddressesAnswers(t *testing.T) {
	tests := []struct {
		name string
		args namedAddresses
		live string
		want dialOutcome
	}{
		{
			name: "one address keeps the whole timeout and waits for nothing",
			args: namedAddresses{
				found: addressesUpTo(1),
			},
			live: "192.0.2.1:4222",
			want: dialOutcome{
				slowest: farAnswer,
			},
		},
		{
			name: "one of two addresses is dead",
			args: namedAddresses{
				found: addressesUpTo(2),
			},
			live: "192.0.2.2:4222",
			want: dialOutcome{
				slowest: shortestTimeout/2 + farAnswer,
			},
		},
		{
			name: "nine of ten addresses are dead",
			args: namedAddresses{
				found: addressesUpTo(10),
			},
			live: "192.0.2.10:4222",
			want: dialOutcome{
				slowest: shortestTimeout*9/10 + farAnswer,
			},
		},
		{
			name: "the IPv6 address is dead and the IPv4 one answers",
			args: namedAddresses{
				found: []string{"2001:db8::1", "192.0.2.1"},
			},
			live: "192.0.2.1:4222",
			want: dialOutcome{
				slowest: shortestTimeout/2 + farAnswer,
			},
		},
		{
			name: "the IPv4 address is dead and the IPv6 one answers",
			args: namedAddresses{
				found: []string{"192.0.2.1", "2001:db8::1"},
			},
			live: "[2001:db8::1]:4222",
			want: dialOutcome{
				slowest: shortestTimeout/2 + farAnswer,
			},
		},
		{
			name: "the resolver answers late and the addresses share what it left",
			args: namedAddresses{
				found: addressesUpTo(2),
				after: lateLookup,
			},
			live: "192.0.2.2:4222",
			want: dialOutcome{
				slowest: lateLookup + (shortestTimeout-lateLookup)/2 + farAnswer,
			},
		},
		{
			name: "no address answers and the dial ends with its timeout",
			args: namedAddresses{
				found: addressesUpTo(3),
			},
			want: dialOutcome{
				failed:  shuffledDials,
				slowest: shortestTimeout,
			},
		},
		{
			name: "the resolver answers after the timeout",
			args: namedAddresses{
				found: addressesUpTo(1),
				after: 2 * shortestTimeout,
			},
			live: "192.0.2.1:4222",
			want: dialOutcome{
				failed:  shuffledDials,
				slowest: shortestTimeout,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := dialShuffled(t.Context(), namedNetwork{
					namedAddresses: tt.args,
					answeringAddresses: &answeringAddresses{
						live: []string{tt.live},
					},
				})

				if got.failed != tt.want.failed || got.slowest > tt.want.slowest {
					t.Errorf("failed %d of %d dials, the slowest took %v; want %d failed within %v",
						got.failed, shuffledDials, got.slowest, tt.want.failed, tt.want.slowest)
				}
			})
		})
	}
}

func TestALookupThatFindsNoAddressIsADNSFailure(t *testing.T) {
	dialer := cuttingDialer{
		dialer: hostDialer{
			network: namedNetwork{},
			clock:   wallclock.System{},
			timeout: shortestTimeout,
		},
		wire: &wire{},
	}

	conn, err := dialer.Dial("tcp", namedHost)

	reason, _ := Unreachable(err)
	if conn != nil || reason != DialDNS {
		t.Errorf("Dial = %v, %v with reason %q, want no connection and %q", conn, err, reason, DialDNS)
	}
	difftest.Assert(t, "the failure names the host",
		"dial a nats server: look a nats host up: lookup nats.test: the lookup found no address", difftest.ErrText(err))
}

func TestAFailedLookupIsReportedInTheWordsOfTheResolver(t *testing.T) {
	dialer := hostDialer{
		network: namedNetwork{
			namedAddresses: namedAddresses{
				err: errResolverBroken,
			},
		},
		clock:   wallclock.System{},
		timeout: shortestTimeout,
	}

	conn, err := dialer.DialContext(t.Context(), "tcp", namedHost)

	if conn != nil || !errors.Is(err, errResolverBroken) {
		t.Errorf("Dial = %v, %v, want no connection and %v", conn, err, errResolverBroken)
	}
}

type failingAddresses map[string]error

func (f failingAddresses) DialContext(_ context.Context, _, address string) (net.Conn, error) {
	return nil, f[address]
}

type failingNetwork struct {
	namedAddresses
	failingAddresses
}

func dialFailed(cause syscall.Errno) error {
	return &net.OpError{
		Op:  opDial,
		Net: "tcp",
		Err: os.NewSyscallError("connect", cause),
	}
}

func TestTheReasonOfAFailedDialDoesNotDependOnTheOrderOfTheAddresses(t *testing.T) {
	tests := []struct {
		name string
		args [2]error
		want DialReason
	}{
		{
			name: "one times out and the host of the other is down",
			args: [2]error{dialTimedOut("tcp"), dialFailed(syscall.EHOSTDOWN)},
			want: DialNetwork,
		},
		{
			name: "one times out and the other is not permitted",
			args: [2]error{dialTimedOut("tcp"), dialFailed(syscall.EACCES)},
			want: DialNetwork,
		},
		{
			name: "one times out and the other refuses",
			args: [2]error{dialTimedOut("tcp"), dialFailed(syscall.ECONNREFUSED)},
			want: DialNoServers,
		},
		{
			name: "one is not permitted and the other refuses",
			args: [2]error{dialFailed(syscall.EACCES), dialFailed(syscall.ECONNREFUSED)},
			want: DialNoServers,
		},
		{
			name: "neither failure can be waited out",
			args: [2]error{dialFailed(syscall.EHOSTDOWN), dialFailed(syscall.EACCES)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := quietOptions()
			options.URLs = []string{"nats://" + namedHost}
			options.ConnectTimeout = shortestTimeout
			options.Network = failingNetwork{
				found: addressesUpTo(2),
				failingAddresses: failingAddresses{
					"192.0.2.1:4222": tt.args[0],
					"192.0.2.2:4222": tt.args[1],
				},
			}

			met := map[DialReason]int{}
			for range shuffledDials {
				_, err := connect(t.Context(), options, rolePublish)
				reason, _ := Unreachable(err)
				met[reason]++
			}

			difftest.Assert(t, "reasons", map[DialReason]int{
				tt.want: shuffledDials,
			}, met)
		})
	}
}

func TestAnAddressWithoutAPortIsRefusedBeforeTheLookup(t *testing.T) {
	names := natsjstest.UnresolvedName()
	dialer := hostDialer{
		network: names,
		clock:   wallclock.System{},
		timeout: shortestTimeout,
	}

	conn, err := dialer.DialContext(t.Context(), "tcp", "nats.test")

	if _, refused := errors.AsType[*net.AddrError](err); conn != nil || !refused {
		t.Errorf("Dial = %v, %v, want no connection and a refused address", conn, err)
	}
	difftest.Assert(t, "lookups", int64(0), names.Asked())
}

type refusingNetwork struct {
	lookup <-chan struct{}
	shares []<-chan struct{}
	held   int
}

func (r *refusingNetwork) LookupHost(ctx context.Context, _ string) ([]string, error) {
	r.lookup = ctx.Done()
	return addressesUpTo(3), nil
}

func (r *refusingNetwork) DialContext(ctx context.Context, network, _ string) (net.Conn, error) {
	r.held += held(r.shares...)
	r.shares = append(r.shares, ctx.Done())
	return nil, dialTimedOut(network)
}

func held(limits ...<-chan struct{}) int {
	return lo.CountBy(limits, func(limit <-chan struct{}) bool {
		select {
		case <-limit:
			return false
		default:
			return true
		}
	})
}

func TestADialReleasesTheTimeLimitsItSet(t *testing.T) {
	network := &refusingNetwork{}
	dialer := hostDialer{
		network: network,
		clock:   wallclock.System{},
		timeout: time.Hour,
	}

	if conn, err := dialer.DialContext(t.Context(), "tcp", namedHost); conn != nil || err == nil {
		t.Fatalf("Dial = %v, %v, want no connection and an error", conn, err)
	}

	difftest.Assert(t, "addresses tried", 3, len(network.shares))
	difftest.Assert(t, "limits of a tried address still held at the next one", 0, network.held)
	difftest.Assert(t, "limit of the whole dial still held after it", 0, held(network.lookup))
}

func TestEveryAddressOfAHostIsTriedFirstNowAndThen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &answeringAddresses{
			live: []string{"192.0.2.1:4222", "192.0.2.2:4222", "192.0.2.3:4222"},
		}

		dialShuffled(t.Context(), namedNetwork{
			found:              addressesUpTo(3),
			answeringAddresses: network,
		})

		slices.Sort(network.tried)
		difftest.Assert(t, "addresses dialed first", network.live, slices.Compact(network.tried))
	})
}

type countedNetwork struct {
	*net.Resolver
	*answeringAddresses
}

func TestAnAddressLiteralIsNeverLookedUp(t *testing.T) {
	names := natsjstest.UnresolvedName()
	for _, address := range []string{"127.0.0.1:4222", "[::1]:4222"} {
		network := &answeringAddresses{
			live: []string{address},
		}
		dialer := hostDialer{
			network: countedNetwork{
				Resolver:           names.Resolver,
				answeringAddresses: network,
			},
			clock:   wallclock.System{},
			timeout: shortestTimeout,
		}

		_, err := dialer.DialContext(t.Context(), "tcp", address)

		difftest.Assert(t, "dial of "+address, "", difftest.ErrText(err))
		difftest.Assert(t, "dialed", []string{address}, network.tried)
	}
	difftest.Assert(t, "lookups", int64(0), names.Asked())
}

type mappedAddresses struct {
	real   net.Dialer
	target map[string]string
}

func (m *mappedAddresses) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return m.real.DialContext(ctx, network, m.target[address])
}

type mappedNetwork struct {
	namedAddresses
	*mappedAddresses
}

func connectByName(t *testing.T, live, silent string) (*Link, error) {
	t.Helper()
	options := quietOptions()
	options.URLs = []string{"nats://" + namedHost}
	options.ConnectTimeout = silentTimeout
	options.Network = mappedNetwork{
		found: addressesUpTo(2),
		mappedAddresses: &mappedAddresses{
			target: map[string]string{
				"192.0.2.1:4222": natsjstest.HostPort(t, live),
				"192.0.2.2:4222": natsjstest.HostPort(t, silent),
			},
		},
	}
	return connect(t.Context(), options, rolePublish)
}

func TestAHostWithASilentAddressIsConnectedAndReconnected(t *testing.T) {
	cluster := natsjstest.Start(t, 1)
	silent := natsjstest.SilentEndpoint(t)
	var link *Link
	waittest.Settle(t, "a connection past the silent address", waittest.Within, func() error {
		connected, err := connectByName(t, cluster.URLs()[0], silent.URL)
		link = connected
		return err
	})
	t.Cleanup(link.NATS.Close)
	met := silent.Accepted()

	for reconnects := uint64(1); silent.Accepted() == met; reconnects++ {
		if err := link.NATS.ForceReconnect(); err != nil {
			t.Fatalf("drop the live connection: %v", err)
		}
		waittest.Eventually(t, "the link comes back", func() bool {
			return link.Reconnects.Load() == reconnects
		})
	}

	difftest.Assert(t, "round trip after the silent address was met", "", difftest.ErrText(link.NATS.Flush()))
}

type silentNameServer struct {
	address string
	asked   chan struct{}
	ends    atomic.Pointer[error]
}

func listenSilently(t *testing.T) *silentNameServer {
	t.Helper()
	socket := porttest.ListenPacket(t)
	server := &silentNameServer{
		address: socket.LocalAddr().String(),
		asked:   make(chan struct{}),
	}
	go func() {
		if _, _, err := socket.ReadFrom(make([]byte, 1)); err == nil {
			close(server.asked)
		}
	}()
	return server
}

func (s *silentNameServer) servesProduction(t *testing.T) *machineNetwork {
	t.Helper()
	network, ok := (&settled{}).hostNetwork().(*machineNetwork)
	if !ok || network.Resolver.Dial == nil {
		t.Fatal("a link without a given network does not dial the name servers itself")
	}
	dial := network.Resolver.Dial
	network.PreferGo = true
	network.Resolver.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := dial(ctx, porttest.PacketNetwork, s.address)
		socket, dialed := conn.(*net.UDPConn)
		if !dialed {
			return nil, err
		}
		return &lookupSocket{
			UDPConn: socket,
			server:  s,
		}, nil
	}
	return network
}

type lookupSocket struct {
	*net.UDPConn
	server *silentNameServer
}

func (s *lookupSocket) SetDeadline(time.Time) error {
	return s.UDPConn.SetDeadline(time.Now().Add(waittest.Within))
}

func (s *lookupSocket) Read(data []byte) (int, error) {
	read, err := s.UDPConn.Read(data)
	s.server.ends.CompareAndSwap(nil, &err)
	return read, err
}

func TestACancelledDialEndsTheLookupANameServerNeverAnswers(t *testing.T) {
	tests := []struct {
		name string
		args func(ctx context.Context, settings ConnSettings) error
	}{
		{
			name: "the dial of the roles",
			args: dialRoles,
		},
		{
			name: "the url pass",
			args: passURLs,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := listenSilently(t)
			settings, err := NewConnSettings(&ConnOptions{
				Name:           "silent-name-server",
				URLs:           []string{"tls://faultline-unanswered.invalid:4222"},
				CredsFile:      natsjstest.WriteCreds(t),
				Clock:          wallclock.System{},
				ConnectTimeout: MaxConnectTimeout,
				Network:        server.servesProduction(t),
			})
			if err != nil {
				t.Fatalf("NewConnSettings: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ended := make(chan error, 1)
			go func() {
				ended <- tt.args(ctx, settings)
			}()
			select {
			case <-server.asked:
				cancel()
			case err := <-ended:
				t.Fatalf("the dial ended before its lookup was sent: %v", err)
			}

			if err := <-ended; !errors.Is(err, context.Canceled) {
				t.Errorf("the dial = %v, want its cancel", err)
			}
			if err := *server.ends.Load(); !errors.Is(err, net.ErrClosed) {
				t.Errorf("the wait for the name server ended with %v, want its socket closed by the cancel", err)
			}
		})
	}
}

func TestOnlyACancelClosesTheSocketOfALookup(t *testing.T) {
	tests := []struct {
		name string
		args func(ctx context.Context) (context.Context, context.CancelFunc)
		want bool
	}{
		{
			name: "a lookup that is given up",
			args: func(ctx context.Context) (context.Context, context.CancelFunc) {
				given, cancel := context.WithCancel(ctx)
				time.AfterFunc(leaveAfter, cancel)
				return given, cancel
			},
			want: true,
		},
		{
			name: "a lookup whose time is up keeps its timeout error",
			args: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, leaveAfter)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := porttest.ListenPacket(t).LocalAddr().String()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := tt.args(t.Context())
				defer cancel()
				conn, err := dialNameServer(ctx, porttest.PacketNetwork, server)
				if err != nil {
					t.Fatalf("dialNameServer: %v", err)
				}

				<-ctx.Done()
				synctest.Wait()

				difftest.Assert(t, "closed", tt.want, errors.Is(conn.Close(), net.ErrClosed))
			})
		})
	}
}
