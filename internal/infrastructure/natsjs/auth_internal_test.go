package natsjs

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
)

const (
	wrongServerName = "wrong.invalid"
	rightServerName = "localhost"
	certSubject     = "CN=role"
	certPassword    = "pw"
	dialWithin      = 2 * time.Second
	tlsRequiredInfo = "INFO {\"tls_required\":true}\r\n"
)

var errRejectedClient = errors.New("the test server rejects every client")

func passwordRequired(options *server.Options) {
	options.Users = []*server.User{
		{
			Username: certSubject,
			Password: certPassword,
		},
	}
}

func connectTo(t *testing.T, raw string, settings ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(raw, settings...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func subjectWithPassword(options *server.Options) {
	options.Users = []*server.User{
		{
			Username: certSubject,
			Password: certPassword,
		},
	}
}

func subjectAsNoAuth(options *server.Options) {
	subjectWithPassword(options)
	options.NoAuthUser = certSubject
}

type connectionCheck func(tls.ConnectionState) error

func serveHandshakes(t *testing.T, issued tlstest.Issued, version uint16, hold bool, verify connectionCheck) string {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		t.Fatalf("load %s: %v", issued.CertFile, err)
	}
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	served := make(chan struct{})
	t.Cleanup(func() {
		closeListener(t, listener)
		<-served
	})
	go func() {
		defer close(served)
		holdHandshakes(t, listener, &tls.Config{
			Certificates:     []tls.Certificate{pair},
			MinVersion:       version,
			MaxVersion:       version,
			ClientAuth:       tls.RequestClientCert,
			VerifyConnection: verify,
		}, hold)
	}()
	return "nats://" + listener.Addr().String()
}

func holdHandshakes(t *testing.T, listener net.Listener, config *tls.Config, hold bool) {
	var held sync.WaitGroup
	defer held.Wait()
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		held.Go(func() {
			defer closeQuietly(t, conn)
			if _, err := conn.Write([]byte(tlsRequiredInfo)); err != nil {
				return
			}
			if err := tls.Server(conn, config).HandshakeContext(t.Context()); err != nil || !hold {
				return
			}
			<-t.Context().Done()
		})
	}
}

func rejectEveryClient(tls.ConnectionState) error {
	return errRejectedClient
}

func closeListener(t *testing.T, listener net.Listener) {
	t.Helper()
	if err := listener.Close(); err != nil {
		t.Errorf("close the listener: %v", err)
	}
}

func closeQuietly(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Logf("close the held connection: %v", err)
	}
}

func TestAStrippedDialIsARefusalOnlyAfterTheServerIsReached(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	dnsOnly := authority.IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName: "nats",
		},
		Usage:    x509.ExtKeyUsageServerAuth,
		DNSNames: []string{rightServerName},
	})
	role := authority.IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName: "role",
		},
		Usage: x509.ExtKeyUsageClientAuth,
	})
	admitting := natsjstest.StartWithoutJetStream(t, natsjstest.ServeTLS(t, authority, dnsOnly, false), subjectAsNoAuth)
	verifying := natsjstest.StartWithoutJetStream(t, natsjstest.ServeTLS(t, authority, dnsOnly, true))
	passwordOnly := natsjstest.StartWithoutJetStream(t, natsjstest.ServeTLS(t, authority, dnsOnly, false), subjectWithPassword)
	hanging := serveHandshakes(t, dnsOnly, tls.VersionTLS13, true, nil)
	closing := serveHandshakes(t, dnsOnly, tls.VersionTLS13, false, nil)
	oldTLS := serveHandshakes(t, dnsOnly, tls.VersionTLS12, false, nil)
	otherAlert := serveHandshakes(t, dnsOnly, tls.VersionTLS13, false, rejectEveryClient)
	options := &ConnOptions{
		Name:           "stripped-dial-test",
		ConnectTimeout: dialWithin,
		TLSCAFile:      authority.CAFile,
		TLSCertFile:    role.CertFile,
		TLSKeyFile:     role.KeyFile,
		Identity: Identity{
			CertificateNames: []string{certSubject},
		},
	}
	type args struct {
		node           reachedNode
		budget         time.Duration
		connectTimeout time.Duration
	}
	type want struct {
		refused    bool
		unverified bool
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "the wrong name fails verification and is not a refusal",
			args: args{
				node: reachedNode{
					url:        admitting,
					serverName: wrongServerName,
					secure:     true,
				},
			},
			want: want{
				unverified: true,
			},
		},
		{
			name: "the right name reaches the server, which admits the certless dial",
			args: args{
				node: reachedNode{
					url:        admitting,
					serverName: rightServerName,
					secure:     true,
				},
			},
			wantErr: ErrAnonymousAdmitted,
		},
		{
			name: "a verifying server reached under the right name refuses the certless dial",
			args: args{
				node: reachedNode{
					url:        verifying,
					serverName: rightServerName,
					secure:     true,
				},
			},
			want: want{
				refused: true,
			},
		},
		{
			name: "a server reached under the right name that rejects the certless user refuses it",
			args: args{
				node: reachedNode{
					url:        passwordOnly,
					serverName: rightServerName,
					secure:     true,
				},
			},
			want: want{
				refused: true,
			},
		},
		{
			name: "a server that stays silent after the handshake past the connect timeout is not a refusal",
			args: args{
				node: reachedNode{
					url:        hanging,
					serverName: rightServerName,
					secure:     true,
				},
				connectTimeout: dialWithin / 4,
			},
		},
		{
			name: "a server that closes the stream right after the handshake is not a refusal",
			args: args{
				node: reachedNode{
					url:        closing,
					serverName: rightServerName,
					secure:     true,
				},
			},
		},
		{
			name: "a server reached under the right name that sends another alert than certificate required is not a refusal",
			args: args{
				node: reachedNode{
					url:        otherAlert,
					serverName: rightServerName,
					secure:     true,
				},
			},
		},
		{
			name: "a node that is never reached is not a refusal",
			args: args{
				node: reachedNode{
					url:    natsjstest.RefusedURL(t),
					secure: true,
				},
			},
			wantErr: nats.ErrNoServers,
		},
		{
			name: "a server below TLS 1.3 is never reached, so its closed dial is not a refusal",
			args: args{
				node: reachedNode{
					url:        oldTLS,
					serverName: rightServerName,
					secure:     true,
				},
			},
		},
		{
			name: "a stop after the server was reached is not a refusal",
			args: args{
				node: reachedNode{
					url:        hanging,
					serverName: rightServerName,
					secure:     true,
				},
				budget: dialWithin / 4,
			},
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			budget := dialWithin
			if tt.args.budget > 0 {
				budget = tt.args.budget
			}
			ctx, cancel := context.WithTimeout(t.Context(), budget)
			defer cancel()

			dial := *options
			if tt.args.connectTimeout > 0 {
				dial.ConnectTimeout = tt.args.connectTimeout
			}

			err := refusesWithoutIdentity(ctx, &settled{
				ConnOptions: dial,
			}, tt.args.node)

			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("refusesWithoutIdentity = %v, want %v", err, tt.wantErr)
			}
			_, unverified := errors.AsType[*tls.CertificateVerificationError](err)
			got := want{
				refused:    err == nil,
				unverified: unverified,
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("refusal (-want +got):\n%s; err = %v", diff, err)
			}
		})
	}
}

func TestAnAnonymousUserIsAdmittedOnlyWithAuthAndAName(t *testing.T) {
	open := connectTo(t, natsjstest.StartWithoutJetStream(t))
	guarded := connectTo(t, natsjstest.StartWithoutJetStream(t, passwordRequired), nats.UserInfo(certSubject, certPassword))
	certOnly := Identity{
		CertificateNames: []string{certSubject},
	}
	type args struct {
		identity Identity
		nc       *nats.Conn
		user     string
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
	}{
		{
			name: "a creds identity on a server without auth",
			args: args{
				nc: open,
			},
			wantErr: ErrAnonymousAdmitted,
		},
		{
			name: "a certificate identity that lands on no user of a server with auth",
			args: args{
				identity: certOnly,
				nc:       guarded,
			},
			wantErr: ErrAnonymousAdmitted,
		},
		{
			name: "a certificate identity that lands on its subject",
			args: args{
				identity: certOnly,
				nc:       guarded,
				user:     certSubject,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.args.identity.Admits(tt.args.nc, tt.args.user)

			if diff := cmp.Diff(tt.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("Admits (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAFailedUserInfoRequestNamesADeniedInbox(t *testing.T) {
	raw := natsjstest.StartWithoutJetStream(t)
	type args struct {
		denied bool
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr error
	}{
		{
			name: "a denied inbox stays next to the request error",
			args: args{
				denied: true,
			},
			want:    "request $SYS.REQ.USER.INFO: " + context.Canceled.Error() + "\n" + ErrInboxPrefixDenied.Error(),
			wantErr: ErrInboxPrefixDenied,
		},
		{
			name:    "without a denial the request error is the reason",
			want:    "request $SYS.REQ.USER.INFO: " + context.Canceled.Error(),
			wantErr: context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := &Violations{
				inboxPrefix: ownInboxPrefix,
			}
			if tt.args.denied {
				violations.consume(violation("Subscription", ownInboxPrefix+".abc.*"))
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()

			_, err := userOf(canceled, &Link{
				NATS: connectTo(t, raw),
				Identity: Identity{
					CertificateNames: []string{certSubject},
				},
				Violations: violations,
			})

			if !errors.Is(err, tt.wantErr) || !errors.Is(err, context.Canceled) {
				t.Fatalf("userOf = %v, want %v and %v", err, tt.wantErr, context.Canceled)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("userOf (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAClosedConnectionHasNoReachedNode(t *testing.T) {
	nc := connectTo(t, natsjstest.StartWithoutJetStream(t))
	nc.Close()

	_, err := nodeOf(nc)

	if !errors.Is(err, nats.ErrDisconnected) {
		t.Fatalf("nodeOf = %v, want %v", err, nats.ErrDisconnected)
	}
	if diff := cmp.Diff("reached node: "+nats.ErrDisconnected.Error(), err.Error()); diff != "" {
		t.Errorf("nodeOf (-want +got):\n%s", diff)
	}
}

type verdictServer struct {
	url    string
	dialed *atomic.Int32
}

type serverVerdict string

const (
	serverRefuses serverVerdict = "refused"
	serverLoses   serverVerdict = "lost"
	serverAnswers serverVerdict = "answer"
)

const certlessAnswer = "-ERR 'Authorization Violation'\r\n"

func serveVerdicts(t *testing.T, issued tlstest.Issued, verdicts []serverVerdict) verdictServer {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		t.Fatalf("load %s: %v", issued.CertFile, err)
	}
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	served := make(chan struct{})
	t.Cleanup(func() {
		closeListener(t, listener)
		<-served
	})
	dialed := new(atomic.Int32)
	go func() {
		defer close(served)
		answerVerdicts(t, listener, pair, verdicts, dialed)
	}()
	return verdictServer{
		url:    "nats://" + listener.Addr().String(),
		dialed: dialed,
	}
}

func answerVerdicts(t *testing.T, listener net.Listener, pair tls.Certificate, verdicts []serverVerdict, dialed *atomic.Int32) {
	var held sync.WaitGroup
	defer held.Wait()
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		next := verdictAt(verdicts, int(dialed.Add(1))-1)
		held.Go(func() {
			defer closeQuietly(t, conn)
			if _, err := conn.Write([]byte(tlsRequiredInfo)); err != nil {
				return
			}
			give(t, conn, pair, next)
		})
	}
}

func verdictAt(verdicts []serverVerdict, dial int) serverVerdict {
	if dial < len(verdicts) {
		return verdicts[dial]
	}
	return serverRefuses
}

func give(t *testing.T, conn net.Conn, pair tls.Certificate, given serverVerdict) {
	if given == serverRefuses {
		refuseCertless(t, conn, pair)
		return
	}
	session := tls.Server(conn, verdictConfig(pair, tls.RequestClientCert))
	if err := session.HandshakeContext(t.Context()); err != nil {
		return
	}
	if given == serverLoses {
		resetOnClose(t, conn)
		return
	}
	if _, err := session.Write([]byte(certlessAnswer)); err != nil {
		return
	}
	awaitHangUp(t, conn)
}

func refuseCertless(t *testing.T, conn net.Conn, pair tls.Certificate) {
	if err := tls.Server(conn, verdictConfig(pair, tls.RequireAnyClientCert)).HandshakeContext(t.Context()); err == nil {
		t.Error("the verdict server admitted a certless client")
		return
	}
	awaitHangUp(t, conn)
}

func awaitHangUp(t *testing.T, conn net.Conn) {
	stop := context.AfterFunc(t.Context(), func() {
		closeQuietly(t, conn)
	})
	defer stop()
	if _, err := io.Copy(io.Discard, conn); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Logf("wait for the certless client to hang up: %v", err)
	}
}

func verdictConfig(pair tls.Certificate, auth tls.ClientAuthType) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{pair},
		MinVersion:   tls.VersionTLS13,
		ClientAuth:   auth,
	}
}

func resetOnClose(t *testing.T, conn net.Conn) {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		t.Errorf("accepted %T, want a TCP connection", conn)
		return
	}
	if err := tcp.SetLinger(0); err != nil {
		t.Errorf("set linger: %v", err)
	}
}

func TestALostVerdictIsReadByACertlessProbe(t *testing.T) {
	authority := tlstest.NewAuthority(t)
	serverCert := authority.IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName: "nats",
		},
		Usage:    x509.ExtKeyUsageServerAuth,
		DNSNames: []string{rightServerName},
	})
	options := &ConnOptions{
		Name:           "lost-verdict-test",
		ConnectTimeout: dialWithin,
		TLSCAFile:      authority.CAFile,
		Identity: Identity{
			CertificateNames: []string{certSubject},
		},
	}
	type args struct {
		verdicts []serverVerdict
	}
	type want struct {
		refused bool
		dialed  int32
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "a refusal read on the stripped dial needs no probe",
			args: args{
				verdicts: []serverVerdict{serverRefuses},
			},
			want: want{
				refused: true,
				dialed:  1,
			},
		},
		{
			name: "a verdict lost to a reset is read by the certless probe and counts as refused",
			args: args{
				verdicts: []serverVerdict{serverLoses, serverRefuses},
			},
			want: want{
				refused: true,
				dialed:  2,
			},
		},
		{
			name: "a verdict lost on the probe too stays unresolved and the node is not dialled again",
			args: args{
				verdicts: []serverVerdict{serverLoses, serverLoses, serverRefuses},
			},
			want: want{
				dialed: 2,
			},
			wantErr: errVerdictLost,
		},
		{
			name: "a server that answers the certless probe instead of demanding a certificate is not a refusal",
			args: args{
				verdicts: []serverVerdict{serverLoses, serverAnswers},
			},
			want: want{
				dialed: 2,
			},
			wantErr: errCertlessReply,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := serveVerdicts(t, serverCert, tt.args.verdicts)
			ctx, cancel := context.WithTimeout(t.Context(), dialWithin)
			defer cancel()

			owned := &settled{
				ConnOptions: *options,
			}
			err := refusesWithoutIdentity(ctx, owned, reachedNode{
				url:        server.url,
				serverName: rightServerName,
				secure:     true,
			})

			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("refusesWithoutIdentity = %v, want %v", err, tt.wantErr)
			}
			got := want{
				refused: err == nil,
				dialed:  server.dialed.Load(),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("stripped dial (-want +got):\n%s; err = %v", diff, err)
			}
		})
	}
}

func TestTheCertlessProbeReadsOnlyAnINFOLine(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		wantErr error
	}{
		{
			name: "an INFO line alone lets the handshake start",
			args: tlsRequiredInfo,
		},
		{
			name:    "a server that does not open with INFO is not probed",
			args:    "PING\r\n",
			wantErr: errNoInfo,
		},
		{
			name:    "bytes after the INFO line would be lost to the handshake",
			args:    tlsRequiredInfo + "PING\r\n",
			wantErr: errInfoOverrun,
		},
		{
			name:    "a server that also takes plaintext clients would admit one without a certificate",
			args:    "INFO {\"tls_available\":true}\r\n",
			wantErr: ErrPlaintextAllowed,
		},
		{
			name:    "an INFO line that is not JSON is not trusted",
			args:    "INFO {\"tls_required\":\r\n",
			wantErr: errInfoUnreadable,
		},
		{
			name:    "a server that closes before its INFO line ends",
			args:    "INFO {}",
			wantErr: io.EOF,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer closeQuietly(t, client)
			written := make(chan struct{})
			go func() {
				defer close(written)
				defer closeQuietly(t, server)
				if _, err := server.Write([]byte(tt.args)); err != nil {
					t.Errorf("write INFO: %v", err)
				}
			}()

			err := readInfo(client)
			<-written

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("readInfo = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
