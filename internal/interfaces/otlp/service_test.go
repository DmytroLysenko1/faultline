package otlp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	nilDereferenceType  = "runtime.errorString"
	listenerBufferBytes = 1 << 20
	foreignScheme       = "Basic bm90OmJlYXJlcg=="
	unparsableToken     = "not-a-token"
	withinTheWindow     = ActiveTokenWindow - time.Second
	pastTheWindow       = ActiveTokenWindow + time.Second
	quietPeriods        = 7
	memoryOrigin        = "http://bufconn"
)

var (
	errDirectoryBroken        = errors.New("token directory is broken")
	errOneConnectionPerClient = errors.New("the client has used its one connection")
)

type exportVerdict string

const (
	exportAccepted        exportVerdict = "accepted"
	exportThrottled       exportVerdict = "throttled"
	exportUnauthenticated exportVerdict = "unauthenticated"
	exportFailed          exportVerdict = "failed"
	exportUnavailable     exportVerdict = "service unavailable"
)

func verdictOfCode(code codes.Code) exportVerdict {
	switch code {
	case codes.OK:
		return exportAccepted
	case codes.ResourceExhausted:
		return exportThrottled
	case codes.Unauthenticated:
		return exportUnauthenticated
	case codes.Internal:
		return exportFailed
	case codes.Unavailable:
		return exportUnavailable
	default:
		return exportVerdict(code.String())
	}
}

func verdictOfStatus(code int) exportVerdict {
	switch code {
	case http.StatusOK:
		return exportAccepted
	case http.StatusTooManyRequests:
		return exportThrottled
	case http.StatusUnauthorized:
		return exportUnauthenticated
	case http.StatusInternalServerError:
		return exportFailed
	case http.StatusServiceUnavailable:
		return exportUnavailable
	default:
		return exportVerdict(strconv.Itoa(code))
	}
}

type portClient interface {
	start(t *testing.T, authorization string) <-chan exportVerdict
	hangUp()
}

type limitedPort struct {
	listener *connlimit.Listener
	dial     func(t *testing.T) portClient
}

type portSetup struct {
	maxConnections int
	acceptor       otlptest.AcceptorFunc
	authenticator  authenticator
	admission      admission.Limits
	logs           slog.Handler
	secure         bool
}

func portFor(maxConnections int, acceptor otlptest.AcceptorFunc) portSetup {
	return portSetup{
		maxConnections: maxConnections,
		acceptor:       acceptor,
		authenticator:  otlptest.AuthenticatorFunc(otlptest.AdmitAsItsID),
		admission:      AdmissionLimits(unlimitedRate),
		logs:           slog.DiscardHandler,
	}
}

type portCase struct {
	name  string
	serve func(t *testing.T, setup portSetup) limitedPort
}

func bothPorts() []portCase {
	return []portCase{
		{
			name: httpPortName,
			serve: func(t *testing.T, setup portSetup) limitedPort {
				t.Helper()
				return serveHTTPPort(t, setup, false).limitedPort
			},
		},
		{
			name: "http over tls",
			serve: func(t *testing.T, setup portSetup) limitedPort {
				t.Helper()
				return serveHTTPPort(t, setup, true).limitedPort
			},
		},
		{
			name:  grpcPortName,
			serve: serveGRPCPort,
		},
	}
}

type grpcClient struct {
	t    *testing.T
	conn *grpc.ClientConn
}

func (c grpcClient) start(t *testing.T, authorization string) <-chan exportVerdict {
	t.Helper()
	ctx := t.Context()
	if authorization != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, authorizationHeader, authorization)
	}
	request := ptraceotlp.NewExportRequestFromTraces(oneSpan())
	verdicts := make(chan exportVerdict, 1)
	go func() {
		_, err := ptraceotlp.NewGRPCClient(c.conn).Export(ctx, request)
		verdicts <- verdictOfCode(status.Code(err))
	}()
	return verdicts
}

func (c grpcClient) hangUp() {
	if err := c.conn.Close(); err != nil && status.Code(err) != codes.Canceled {
		c.t.Errorf("close the client: %v", err)
	}
}

func serveGRPCPort(t *testing.T, setup portSetup) limitedPort {
	t.Helper()
	return serveIngest(t, setup).grpcPort
}

func dialGRPC(t *testing.T, listener *otlptest.MemoryListener, trusting *tls.Config) grpcClient {
	t.Helper()
	var dialled atomic.Bool
	conn, err := grpc.NewClient(otlptest.BufconnAddress,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			if dialled.Swap(true) {
				return nil, errOneConnectionPerClient
			}
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(transportCredentials(trusting)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	client := grpcClient{
		t:    t,
		conn: conn,
	}
	t.Cleanup(client.hangUp)
	return client
}

func transportCredentials(trusting *tls.Config) credentials.TransportCredentials {
	if trusting == nil {
		return insecure.NewCredentials()
	}
	secured := trusting.Clone()
	secured.NextProtos = nil
	return credentials.NewTLS(secured)
}

type httpClient struct {
	*rawClient
}

func (c httpClient) start(t *testing.T, authorization string) <-chan exportVerdict {
	t.Helper()
	return c.ask(authorizedBy(exportOf(t), authorization))
}

func (c httpClient) ask(request rawRequest) <-chan exportVerdict {
	c.send(request)
	return c.verdict()
}

func (c httpClient) verdict() <-chan exportVerdict {
	verdicts := make(chan exportVerdict, 1)
	go func() {
		read := c.statuses(1)
		if len(read) == 0 {
			verdicts <- exportUnavailable
			return
		}
		verdicts <- verdictOfStatus(read[0])
	}()
	return verdicts
}

func authorizedBy(request rawRequest, authorization string) rawRequest {
	request = unauthenticated(request)
	if authorization != "" {
		request.headers = append(request.headers, "Authorization: "+authorization)
	}
	return request
}

type httpPort struct {
	limitedPort
	httpDialer
	fixture serverFixture
}

func serveHTTPPort(t *testing.T, setup portSetup, secure bool) httpPort {
	t.Helper()
	inner := newPipeListener()
	listener := otlptest.Limited(t, inner, ConnectionLimits(setup.maxConnections), wallclock.System{})
	certificate, trusting := transportOf(t, secure)
	fixture := newRunFixture(t, &traceReceiver{
		acceptor: setup.acceptor,
	}).behind(listener)
	fixture = fixture.admittedBy(otlptest.Gate(t, setup.admission))
	fixture.export.gate = NewTap(setup.authenticator, DefaultOptions(slog.New(setup.logs), wallclock.System{}))
	served := serverWith(t, fixture, certificate)
	served.serve(t, listener)
	dialer := httpDialer{
		inner:    inner,
		trusting: trusting,
	}
	return httpPort{
		listener:   listener,
		dial:       dialer.dialAny,
		httpDialer: dialer,
		fixture:    served,
	}
}

func (p httpPort) dialInWholeRecords(t *testing.T, secure bool) *rawClient {
	t.Helper()
	conn := p.inner.connect(t)
	if !secure {
		return newRawClient(t, conn)
	}
	return newRawClient(t, dialRecords(t, conn, p.trusting))
}

type httpDialer struct {
	inner    *pipeListener
	trusting *tls.Config
}

func (d httpDialer) dialHTTP(t *testing.T) httpClient {
	t.Helper()
	conn := d.inner.connect(t)
	if d.trusting != nil {
		conn = tls.Client(conn, d.trusting)
	}
	return httpClient{
		rawClient: newRawClient(t, conn),
	}
}

func (d httpDialer) dialAny(t *testing.T) portClient {
	t.Helper()
	return d.dialHTTP(t)
}

func export(t *testing.T, client portClient, authorization string) exportVerdict {
	t.Helper()
	verdict := <-client.start(t, authorization)
	synctest.Wait()
	return verdict
}

func mustAccept(t *testing.T, client portClient, authorization string) {
	t.Helper()
	if verdict := export(t, client, authorization); verdict != exportAccepted {
		t.Fatalf("the export was %s, want it %s", verdict, exportAccepted)
	}
}

func (p limitedPort) newcomer(t *testing.T, authorization string) exportVerdict {
	t.Helper()
	client := p.dial(t)
	defer client.hangUp()
	return export(t, client, authorization)
}

func (p limitedPort) settled() connlimit.Stats {
	synctest.Wait()
	return p.listener.Stats()
}

type parkingAcceptor struct {
	parking atomic.Bool
	release chan struct{}
}

func newParkingAcceptor() *parkingAcceptor {
	return &parkingAcceptor{
		release: make(chan struct{}),
	}
}

func (a *parkingAcceptor) accept(context.Context, ingest.AcceptCommand) (ingest.AcceptResult, error) {
	if a.parking.Load() {
		<-a.release
	}
	return ingest.AcceptResult{}, nil
}

func (a *parkingAcceptor) park(t *testing.T, client portClient, authorization string) <-chan exportVerdict {
	t.Helper()
	a.parking.Store(true)
	verdict := client.start(t, authorization)
	synctest.Wait()
	a.parking.Store(false)
	return verdict
}

func acceptingAll(context.Context, ingest.AcceptCommand) (ingest.AcceptResult, error) {
	return ingest.AcceptResult{}, nil
}

type portOutcome struct {
	Newcomer exportVerdict
	Veteran  exportVerdict
	Stats    connlimit.Stats
}

func newcomerRefused() portOutcome {
	return portOutcome{
		Newcomer: exportUnavailable,
		Veteran:  exportAccepted,
		Stats: connlimit.Stats{
			Open:     1,
			Accepted: 1,
			Refused:  1,
		},
	}
}

func veteranLapsed() portOutcome {
	return portOutcome{
		Newcomer: exportAccepted,
		Stats: connlimit.Stats{
			Accepted:      2,
			EvictedLapsed: 1,
		},
	}
}

func idleTwinEvicted() portOutcome {
	return portOutcome{
		Newcomer: exportAccepted,
		Veteran:  exportAccepted,
		Stats: connlimit.Stats{
			Open:             1,
			Accepted:         3,
			EvictedOverShare: 1,
		},
	}
}

func TestAnInFlightRequestIsNeverLapsed(t *testing.T) {
	for _, tt := range bothPorts() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := newParkingAcceptor()
				port := tt.serve(t, portFor(1, acceptor.accept))
				inFlight := acceptor.park(t, port.dial(t), bearerOf(otlptest.Token))
				synctest.Sleep(MaxConnectionIdle + time.Second)
				newcomer := port.newcomer(t, bearerOf(otlptest.Token))
				close(acceptor.release)
				got := portOutcome{
					Newcomer: newcomer,
					Veteran:  <-inFlight,
					Stats:    port.settled(),
				}
				if diff := cmp.Diff(newcomerRefused(), got); diff != "" {
					t.Errorf("a request longer than the idle limit on a full port (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestAConnectionAtItsAgeLimitLetsTheLongestExportFinish(t *testing.T) {
	type outcome struct {
		BeforeTheLimit connectivity.State
		AfterTheLimit  connectivity.State
		Export         exportVerdict
	}
	synctest.Test(t, func(t *testing.T) {
		acceptor := newParkingAcceptor()
		client := dialGRPCOf(t, serveIngest(t, portFor(1, acceptor.accept)))
		inFlight := acceptor.park(t, client, bearerOf(otlptest.Token))
		got := outcome{
			BeforeTheLimit: client.conn.GetState(),
		}
		client.conn.WaitForStateChange(t.Context(), connectivity.Ready)
		got.AfterTheLimit = client.conn.GetState()
		synctest.Sleep(SlotHoldLimit + longestPublish - justInTime)
		close(acceptor.release)
		got.Export = <-inFlight
		want := outcome{
			BeforeTheLimit: connectivity.Ready,
			AfterTheLimit:  connectivity.Idle,
			Export:         exportAccepted,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("an export that ends %s after its connection reached the age limit (-want +got):\n%s",
				SlotHoldLimit+longestPublish-justInTime, diff)
		}
	})
}

func TestAStalledContinueHoldsAFullPortOnlyUntilTheSlotLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(1, acceptingAll), false)
		veteran := port.dialHTTP(t)
		mustAccept(t, veteran, bearerOf(otlptest.Token))
		stream := expectingContinue(exportOf(t)).encoded()
		veteran.sendBytes(stream[:len(stream)-unsentTailBytes])
		synctest.Sleep(SlotHoldLimit - time.Second)
		stranger := bearerOf(otlptest.TokenOf(otlptest.StrangerID))
		early := port.newcomer(t, stranger)
		synctest.Sleep(2 * time.Second)
		got := []exportVerdict{early, port.newcomer(t, stranger)}
		want := []exportVerdict{exportUnavailable, exportAccepted}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("newcomers before and after the slot limit (-want +got):\n%s", diff)
		}
	})
}

type quietTokenCase struct {
	name      string
	admission admission.Limits
	leave     func(t *testing.T, port limitedPort) portClient
}

func quietTokenCases() []quietTokenCase {
	return []quietTokenCase{
		{
			name:      "after an accepted export",
			admission: AdmissionLimits(unlimitedRate),
			leave: func(t *testing.T, port limitedPort) portClient {
				t.Helper()
				veteran := port.dial(t)
				mustAccept(t, veteran, bearerOf(otlptest.Token))
				return veteran
			},
		},
		{
			name:      "after a throttled export",
			admission: AdmissionLimits(rateLimitedPerSecond),
			leave: func(t *testing.T, port limitedPort) portClient {
				t.Helper()
				spender := port.dial(t)
				mustAccept(t, spender, bearerOf(otlptest.Token))
				spender.hangUp()
				synctest.Wait()
				veteran := port.dial(t)
				if verdict := export(t, veteran, bearerOf(otlptest.Token)); verdict != exportThrottled {
					t.Fatalf("the export was %s, want it %s", verdict, exportThrottled)
				}
				return veteran
			},
		},
	}
}

func onEveryQuietToken(t *testing.T, check func(t *testing.T, port limitedPort, veteran portClient)) {
	t.Helper()
	for _, port := range bothPorts() {
		for _, tt := range quietTokenCases() {
			t.Run(port.name+" "+tt.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					setup := portFor(1, acceptingAll)
					setup.admission = tt.admission
					served := port.serve(t, setup)
					check(t, served, tt.leave(t, served))
				})
			})
		}
	}
}

func TestAnIdleTokenIsEvictedAsLapsed(t *testing.T) {
	onEveryQuietToken(t, func(t *testing.T, port limitedPort, _ portClient) {
		t.Helper()
		want := veteranLapsed()
		want.Stats.Accepted = port.settled().Accepted + 1
		synctest.Sleep(pastTheWindow)
		got := portOutcome{
			Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
			Stats:    port.settled(),
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a newcomer after the token was quiet for longer than the window (-want +got):\n%s", diff)
		}
	})
}

func TestATokenQuietForLessThanTheWindowKeepsItsConnection(t *testing.T) {
	onEveryQuietToken(t, func(t *testing.T, port limitedPort, veteran portClient) {
		t.Helper()
		want := newcomerRefused()
		want.Stats.Accepted = port.settled().Accepted
		synctest.Sleep(withinTheWindow)
		got := portOutcome{
			Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
			Veteran:  export(t, veteran, bearerOf(otlptest.Token)),
			Stats:    port.settled(),
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a newcomer before the window ends (-want +got):\n%s", diff)
		}
	})
}

func TestAnAuthenticatedRequestKeepsAConnectionFresh(t *testing.T) {
	for _, tt := range bothPorts() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := tt.serve(t, portFor(1, acceptingAll))
				veteran := port.dial(t)
				for range quietPeriods {
					mustAccept(t, veteran, bearerOf(otlptest.Token))
					synctest.Sleep(withinTheWindow)
				}
				got := portOutcome{
					Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
					Veteran:  export(t, veteran, bearerOf(otlptest.Token)),
					Stats:    port.settled(),
				}
				if diff := cmp.Diff(newcomerRefused(), got); diff != "" {
					t.Errorf("a token exporting within every window (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestOverShareSparesTheRequestInFlight(t *testing.T) {
	for _, tt := range bothPorts() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := newParkingAcceptor()
				port := tt.serve(t, portFor(2, acceptor.accept))
				inFlight := acceptor.park(t, port.dial(t), bearerOf(otlptest.Token))
				mustAccept(t, port.dial(t), bearerOf(otlptest.Token))
				newcomer := port.newcomer(t, bearerOf(otlptest.TokenOf(otlptest.StrangerID)))
				close(acceptor.release)
				got := portOutcome{
					Newcomer: newcomer,
					Veteran:  <-inFlight,
					Stats:    port.settled(),
				}
				if diff := cmp.Diff(idleTwinEvicted(), got); diff != "" {
					t.Errorf("a token over its share with one request in flight (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type cancellableAcceptor struct {
	*parkingAcceptor

	cancelled atomic.Int64
}

func (a *cancellableAcceptor) accept(ctx context.Context, _ ingest.AcceptCommand) (ingest.AcceptResult, error) {
	if !a.parking.Load() {
		return ingest.AcceptResult{}, nil
	}
	select {
	case <-ctx.Done():
		a.cancelled.Add(1)
		return ingest.AcceptResult{}, ctx.Err()
	case <-a.release:
		return ingest.AcceptResult{}, nil
	}
}

func TestAnEvictedConnectionCancelsItsRequestInFlight(t *testing.T) {
	type want struct {
		Evicted   exportVerdict
		Surviving exportVerdict
		Newcomer  exportVerdict
		Cancelled int64
		Stats     connlimit.Stats
	}
	for _, tt := range bothPorts() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := &cancellableAcceptor{
					parkingAcceptor: newParkingAcceptor(),
				}
				port := tt.serve(t, portFor(2, acceptor.accept))
				older := acceptor.park(t, port.dial(t), bearerOf(otlptest.Token))
				newer := acceptor.park(t, port.dial(t), bearerOf(otlptest.Token))
				newcomer := port.newcomer(t, bearerOf(otlptest.TokenOf(otlptest.StrangerID)))
				close(acceptor.release)
				got := want{
					Evicted:   <-older,
					Surviving: <-newer,
					Newcomer:  newcomer,
					Cancelled: acceptor.cancelled.Load(),
					Stats:     port.settled(),
				}
				wanted := want{
					Evicted:   exportUnavailable,
					Surviving: exportAccepted,
					Newcomer:  exportAccepted,
					Cancelled: 1,
					Stats: connlimit.Stats{
						Open:             1,
						Accepted:         3,
						EvictedOverShare: 1,
					},
				}
				if diff := cmp.Diff(wanted, got); diff != "" {
					t.Errorf("an eviction with a request in flight (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type panickingError struct{}

func (panickingError) Error() string {
	return panicSecret
}

func (panickingError) Is(error) bool {
	panic(panicSecret)
}

type switchedAuthenticator struct {
	failure atomic.Pointer[error]
}

func (a *switchedAuthenticator) Authenticate(ctx context.Context, token string) (ingestauth.Principal, error) {
	if failure := a.failure.Load(); failure != nil {
		return ingestauth.Principal{}, *failure
	}
	return otlptest.AdmitAsItsID(ctx, token)
}

type rejectedCall struct {
	name          string
	authorization string
	failure       error
	want          exportVerdict
}

func rejectedCalls() []rejectedCall {
	return []rejectedCall{
		{
			name: "no token",
			want: exportUnauthenticated,
		},
		{
			name:          "foreign scheme",
			authorization: foreignScheme,
			want:          exportUnauthenticated,
		},
		{
			name:          "bad token",
			authorization: bearerOf(unparsableToken),
			want:          exportUnauthenticated,
		},
		{
			name:          "stale directory",
			authorization: bearerOf(otlptest.Token),
			failure:       ingestauth.ErrDirectoryStale,
			want:          exportUnavailable,
		},
		{
			name:          "error outside the rules",
			authorization: bearerOf(otlptest.Token),
			failure:       errDirectoryBroken,
			want:          exportFailed,
		},
		{
			name:          "panic while enforcing",
			authorization: bearerOf(otlptest.Token),
			failure:       panickingError{},
			want:          exportFailed,
		},
	}
}

func (r rejectedCall) sentOn(t *testing.T, client portClient, authenticator *switchedAuthenticator) {
	t.Helper()
	if r.failure != nil {
		authenticator.failure.Store(&r.failure)
		defer authenticator.failure.Store(nil)
	}
	if verdict := export(t, client, r.authorization); verdict != r.want {
		t.Fatalf("the rejected export was %s, want it %s", verdict, r.want)
	}
}

type rejectingPort struct {
	limitedPort
	acceptor *parkingAcceptor
	reject   func(t *testing.T, client portClient)
}

func onEveryRejectedCall(t *testing.T, maxConnections int, check func(t *testing.T, port rejectingPort)) {
	t.Helper()
	for _, tt := range rejectedCalls() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := newParkingAcceptor()
				authenticator := &switchedAuthenticator{}
				setup := portFor(maxConnections, acceptor.accept)
				setup.authenticator = authenticator
				check(t, rejectingPort{
					limitedPort: serveGRPCPort(t, setup),
					acceptor:    acceptor,
					reject: func(t *testing.T, client portClient) {
						t.Helper()
						tt.sentOn(t, client, authenticator)
					},
				})
			})
		})
	}
}

func TestARejectedCallDoesNotKeepAConnectionFresh(t *testing.T) {
	onEveryRejectedCall(t, 1, func(t *testing.T, port rejectingPort) {
		t.Helper()
		veteran := port.dial(t)
		mustAccept(t, veteran, bearerOf(otlptest.Token))
		for range quietPeriods {
			synctest.Sleep(withinTheWindow)
			port.reject(t, veteran)
		}
		got := portOutcome{
			Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
			Stats:    port.settled(),
		}
		if diff := cmp.Diff(veteranLapsed(), got); diff != "" {
			t.Errorf("rejected calls within every window (-want +got):\n%s", diff)
		}
	})
}

func TestARefusedCallBesideAnInFlightOneKeepsItsConnectionBusy(t *testing.T) {
	onEveryRejectedCall(t, 1, func(t *testing.T, port rejectingPort) {
		t.Helper()
		veteran := port.dial(t)
		inFlight := port.acceptor.park(t, veteran, bearerOf(otlptest.Token))
		port.reject(t, veteran)
		synctest.Sleep(pastTheWindow)
		newcomer := port.newcomer(t, bearerOf(otlptest.Token))
		close(port.acceptor.release)
		got := portOutcome{
			Newcomer: newcomer,
			Veteran:  <-inFlight,
			Stats:    port.settled(),
		}
		if diff := cmp.Diff(newcomerRefused(), got); diff != "" {
			t.Errorf("a refused call beside one in flight (-want +got):\n%s", diff)
		}
	})
}

func TestARefusedCallBesideAnInFlightOneLeavesOverShareToTheIdleConnection(t *testing.T) {
	onEveryRejectedCall(t, 2, func(t *testing.T, port rejectingPort) {
		t.Helper()
		veteran := port.dial(t)
		inFlight := port.acceptor.park(t, veteran, bearerOf(otlptest.Token))
		port.reject(t, veteran)
		mustAccept(t, port.dial(t), bearerOf(otlptest.Token))
		newcomer := port.newcomer(t, bearerOf(otlptest.TokenOf(otlptest.StrangerID)))
		close(port.acceptor.release)
		got := portOutcome{
			Newcomer: newcomer,
			Veteran:  <-inFlight,
			Stats:    port.settled(),
		}
		if diff := cmp.Diff(idleTwinEvicted(), got); diff != "" {
			t.Errorf("a refused call beside one in flight, the token over its share (-want +got):\n%s", diff)
		}
	})
}

type rejectedFlood struct {
	client   portClient
	parallel int
}

func (f rejectedFlood) pour(t *testing.T) {
	t.Helper()
	for range f.parallel {
		f.client.start(t, bearerOf(unparsableToken))
	}
}

func (f rejectedFlood) pourPastTheWindow(t *testing.T) {
	t.Helper()
	for range pastTheWindow / time.Second {
		f.pour(t)
		synctest.Sleep(time.Second)
	}
	f.pour(t)
}

type rejectedFloodCase struct {
	name        string
	parallel    int
	insideACall bool
}

func rejectedFloodCases() []rejectedFloodCase {
	var cases []rejectedFloodCase
	for _, parallel := range []int{0, 1, 8, 64, 256} {
		cases = append(cases, rejectedFloodCase{
			name:     strconv.Itoa(parallel) + " calls after the export",
			parallel: parallel,
		}, rejectedFloodCase{
			name:        strconv.Itoa(parallel) + " calls started inside the export",
			parallel:    parallel,
			insideACall: true,
		})
	}
	return cases
}

func TestARejectedCallFloodDoesNotKeepAGRPCConnectionFresh(t *testing.T) {
	for _, tt := range rejectedFloodCases() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := newParkingAcceptor()
				port := serveGRPCPort(t, portFor(1, acceptor.accept))
				flood := rejectedFlood{
					client:   port.dial(t),
					parallel: tt.parallel,
				}
				inFlight := acceptor.park(t, flood.client, bearerOf(otlptest.Token))
				if tt.insideACall {
					flood.pour(t)
				}
				close(acceptor.release)
				if verdict := <-inFlight; verdict != exportAccepted {
					t.Fatalf("the export was %s, want it %s", verdict, exportAccepted)
				}
				synctest.Wait()
				flood.pourPastTheWindow(t)
				got := portOutcome{
					Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
				}
				flood.client.hangUp()
				got.Stats = port.settled()
				if diff := cmp.Diff(veteranLapsed(), got); diff != "" {
					t.Errorf("a newcomer beside a flood of rejected calls (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type panickingLogs struct {
	slog.Handler
	on string
}

func (panickingLogs) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h panickingLogs) Handle(_ context.Context, record slog.Record) error {
	if record.Message == h.on {
		panic(panicSecret)
	}
	return nil
}

func TestAPanicPastServeEndsTheBracketOnGRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		results := []ingest.AcceptResult{
			{
				Rejected: 1,
			},
			{},
		}
		setup := portFor(1, func(context.Context, ingest.AcceptCommand) (ingest.AcceptResult, error) {
			result := results[0]
			results = slices.Delete(results, 0, 1)
			return result, nil
		})
		setup.logs = panickingLogs{
			Handler: slog.DiscardHandler,
			on:      otlptest.ExportRejectedEvent,
		}
		port := serveGRPCPort(t, setup)
		panicked := export(t, port.dial(t), bearerOf(otlptest.Token))
		synctest.Sleep(pastTheWindow)
		got := portOutcome{
			Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
			Veteran:  panicked,
			Stats:    port.settled(),
		}
		want := veteranLapsed()
		want.Veteran = exportFailed
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a panic after the export was accepted (-want +got):\n%s", diff)
		}
	})
}

func TestTheStreamsPerConnectionFitTheVisitCounters(t *testing.T) {
	if MaxConcurrentStreams > connlimit.MaxOpenVisits {
		t.Errorf("a connection may run %d calls at once, its counters hold %d", MaxConcurrentStreams, connlimit.MaxOpenVisits)
	}
}

type grpcPanic struct {
	Code    codes.Code
	Message string
	Panics  uint64
	Records []map[string]any
}

func TestAPanicOutsideRunIsAnInternalAnswerOnGRPC(t *testing.T) {
	fixture := newRunFixture(t, acceptFunc(accepting))
	fixture.export.admission = nil
	err := fixture.handleError(t, decodeNothing)
	answer := status.Convert(err)
	got := grpcPanic{
		Code:    answer.Code(),
		Message: answer.Message(),
		Panics:  fixture.export.events.panicCount.Load(),
		Records: logtest.Picked(fixture.logs.All(t, panicEvent), "kind", "type"),
	}
	want := grpcPanic{
		Code:    codes.Internal,
		Message: "internal error",
		Panics:  1,
		Records: []map[string]any{
			{
				"kind": handlerPanicKind,
				"type": nilDereferenceType,
			},
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("handler panic (-want +got):\n%s", diff)
	}
}

type refusedBody struct {
	GRPCStatus  string
	Undecodable uint64
	Records     []map[string]any
}

func postTwice(t *testing.T, listener *otlptest.MemoryListener, body []byte) string {
	t.Helper()
	protocols := &http.Protocols{}
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{
		Protocols: protocols,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport,
	}
	postGRPC(t, client, body)
	return postGRPC(t, client, body)
}

func postGRPC(t *testing.T, client *http.Client, body []byte) string {
	t.Helper()
	post, err := http.NewRequestWithContext(t.Context(), http.MethodPost, memoryOrigin+exportFullMethod, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	post.Header.Set(authorizationHeader, bearerOf(otlptest.Token))
	post.Header.Set("Content-Type", "application/grpc")
	post.Header.Set("Te", "trailers")
	post.Header.Set("Grpc-Encoding", "gzip")
	response, err := client.Do(post)
	if err != nil {
		t.Fatalf("send the request: %v", err)
	}
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatalf("close the answer: %v", err)
	}
	return otlptest.GRPCStatus(response)
}

const secondMessageLogged = "rpc error: code = Internal desc = grpc: failed to unmarshal the received message: " +
	"a call carries one export request, this one sent a second message"

func TestEveryBodyRefusedForGoodOnGRPCIsCountedAndLogged(t *testing.T) {
	tests := []struct {
		name string
		args []byte
		want refusedBody
	}{
		{
			name: "a body over the limit",
			args: otlptest.GRPCMessage(t, otlptest.Gzip(t, make([]byte, MaxRecvMsgBytes+1)), true),
			want: refusedBody{
				GRPCStatus:  "8",
				Undecodable: 2,
				Records: []map[string]any{
					{
						"reason":   "body_too_large",
						"error":    "rpc error: code = ResourceExhausted desc = grpc: received message after decompression larger than max 4194304",
						"token_id": "testtokenid2",
					},
				},
			},
		},
		{
			name: "a broken gzip body",
			args: otlptest.GRPCMessage(t, []byte("not gzip at all"), true),
			want: refusedBody{
				GRPCStatus:  "13",
				Undecodable: 2,
				Records: []map[string]any{
					{
						"reason":   "unreadable",
						"error":    "rpc error: code = Internal desc = grpc: failed to decompress the message: gzip: invalid header",
						"token_id": "testtokenid2",
					},
				},
			},
		},
		{
			name: "a second message in one call",
			args: slices.Repeat(otlptest.GRPCMessage(t, nil, false), 2),
			want: refusedBody{
				GRPCStatus:  "13",
				Undecodable: 2,
				Records: []map[string]any{
					{
						"reason":   "second_message",
						"error":    secondMessageLogged,
						"token_id": "testtokenid2",
					},
				},
			},
		},
		{
			name: "a second message is refused before it is decoded",
			args: slices.Concat(
				otlptest.GRPCMessage(t, nil, false),
				otlptest.GRPCMessage(t, otlptest.Message(resourceSpansField, []byte{truncatedTag}), false),
			),
			want: refusedBody{
				GRPCStatus:  "13",
				Undecodable: 2,
				Records: []map[string]any{
					{
						"reason":   "second_message",
						"error":    secondMessageLogged,
						"token_id": "testtokenid2",
					},
				},
			},
		},
		{
			name: "a malformed body is counted once per request",
			args: otlptest.GRPCMessage(t, otlptest.Message(resourceSpansField, []byte{truncatedTag}), false),
			want: refusedBody{
				GRPCStatus:  "13",
				Undecodable: 2,
				Records: []map[string]any{
					{
						"reason": "malformed",
						"error":  "malformed OTLP request",
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if diff := cmp.Diff(tt.want, refusedTwice(t, tt.args)); diff != "" {
					t.Errorf("two refused requests (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func refusedTwice(t *testing.T, body []byte) refusedBody {
	t.Helper()
	logs := &logtest.Buffer{}
	setup := portFor(1, acceptingAll)
	setup.logs = slog.NewJSONHandler(logs, nil)
	inner := otlptest.ListenInMemory(listenerBufferBytes)
	received := ingestOn(t.Context(), t, setup, Guards{
		GRPC: otlptest.Limited(t, inner, ConnectionLimits(setup.maxConnections), wallclock.System{}),
	})
	serving := start(received.ServeGRPC)
	answered := postTwice(t, inner, body)
	synctest.Wait()
	refused := refusedBody{
		GRPCStatus:  answered,
		Undecodable: received.Stats().Undecodable,
		Records:     logtest.Picked(logs.All(t, "otlp.export.decode_rejected"), "reason", "error", "token_id"),
	}
	if err := errors.Join(received.Close(), serving.result()); err != nil {
		t.Errorf("stop the ingest: %v", err)
	}
	return refused
}
