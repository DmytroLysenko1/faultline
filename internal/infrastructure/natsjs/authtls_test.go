package natsjs_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"net"
	"net/url"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	roleSubject      = "CN=role,OU=ops,O=acme"
	proveAuthPrefix  = "prove NATS auth: "
	anonymousText    = "the NATS server admits a client without this identity"
	plaintextText    = "the NATS server accepts plaintext clients"
	roleCommonName   = "role"
	roleUnit         = "ops"
	roleOrganization = "acme"
	strangerName     = "other"
	appUser          = "app"
	appPassword      = "pw"
	forbiddenWrites  = "forbidden.>"
	localName        = "localhost"
	tlsScheme        = "tls"
	plainScheme      = "nats"
	reachedMark      = "<X>"
	nkeyMark         = "<nkey>"
	verbose          = "CONNECT {\"verbose\":true}\r\n"
	refusedPlainly   = "-ERR 'Authorization Violation'\r\n"
	roleNames        = `certificate names ["CN=role,OU=ops,O=acme"]: `
	untrusted        = false
	verified         = true
)

type authTLS struct {
	authority *tlstest.Authority
	server    tlstest.Issued
	dnsOnly   tlstest.Issued
	role      tlstest.Issued
	stranger  tlstest.Issued
	identity  natsjs.Identity
	nkey      string
}

func newAuthTLS(t *testing.T) *authTLS {
	t.Helper()
	authority := tlstest.NewAuthority(t)
	role := authority.IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName:         roleCommonName,
			OrganizationalUnit: []string{roleUnit},
			Organization:       []string{roleOrganization},
		},
		Usage: x509.ExtKeyUsageClientAuth,
	})
	return &authTLS{
		authority: authority,
		server:    authority.Issue(t, serverName, x509.ExtKeyUsageServerAuth),
		dnsOnly: authority.IssueFor(t, tlstest.Request{
			Subject: pkix.Name{
				CommonName: serverName,
			},
			Usage:    x509.ExtKeyUsageServerAuth,
			DNSNames: []string{localName},
		}),
		role:     role,
		stranger: authority.Issue(t, strangerName, x509.ExtKeyUsageClientAuth),
		identity: natsjs.Identity{
			CertificateNames: natsjs.CertificateNames(leafOf(t, role)),
		},
		nkey: nkeyPublic(t),
	}
}

func leafOf(t *testing.T, issued tlstest.Issued) *x509.Certificate {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		t.Fatalf("load %s: %v", issued.CertFile, err)
	}
	return pair.Leaf
}

func nkeyPublic(t *testing.T) string {
	t.Helper()
	pair, err := nkeys.CreateUser()
	if err != nil {
		t.Fatalf("nkey: %v", err)
	}
	public, err := pair.PublicKey()
	if err != nil {
		t.Fatalf("nkey public key: %v", err)
	}
	return public
}

func restricted() *server.Permissions {
	return &server.Permissions{
		Publish: &server.SubjectPermission{
			Deny: []string{forbiddenWrites},
		},
	}
}

func passwordUserAsNoAuth(name string) func(*server.Options) {
	return func(options *server.Options) {
		options.Users = []*server.User{
			{
				Username:    name,
				Password:    appPassword,
				Permissions: restricted(),
			},
		}
		options.NoAuthUser = name
	}
}

func appWithoutNoAuth(options *server.Options) {
	options.Users = []*server.User{
		{
			Username:    appUser,
			Password:    appPassword,
			Permissions: restricted(),
		},
	}
}

func mappedRole(options *server.Options) {
	natsjstest.MappedUsers(natsjstest.MappedUser{
		Subject: roleSubject,
		Rights: natsjstest.Rights{
			PublishDeny: []string{forbiddenWrites},
		},
	})(options)
}

func nkeyAsNoAuth(public string) func(*server.Options) {
	return func(options *server.Options) {
		options.Nkeys = []*server.NkeyUser{
			{
				Nkey:        public,
				Permissions: restricted(),
			},
		}
		options.NoAuthUser = public
	}
}

func allowNonTLS(options *server.Options) {
	options.AllowNonTLS = true
}

func noSystemAccount(options *server.Options) {
	options.NoSystemAccount = true
}

func (a *authTLS) start(t *testing.T, issued tlstest.Issued, verify bool,
	configure ...func(*server.Options),
) *natsjstest.Cluster {
	t.Helper()
	serve := append([]func(*server.Options){natsjstest.ServeTLS(t, a.authority, issued, verify)}, configure...)
	return natsjstest.Start(t, singleNode, serve...)
}

func (a *authTLS) options(urls ...string) *natsjs.ConnOptions {
	options := unidentifiedOptionsFor(urls)
	options.TLSCAFile = a.authority.CAFile
	options.TLSCertFile = a.role.CertFile
	options.TLSKeyFile = a.role.KeyFile
	return options
}

func urlOf(t *testing.T, scheme, host string, cluster *natsjstest.Cluster) string {
	t.Helper()
	_, port, err := net.SplitHostPort(hostOf(t, cluster.URLs()[0]))
	if err != nil {
		t.Fatalf("split %s: %v", cluster.URLs()[0], err)
	}
	address := &url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(host, port),
	}
	return address.String()
}

type proved struct {
	err     error
	reached string
}

func (a *authTLS) proveDialled(t *testing.T, options *natsjs.ConnOptions, proveWith *natsjs.ConnOptions) error {
	t.Helper()
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer natsunittest.Close(t, conn)
	return natsjs.ProveAuth(t.Context(), conn, natsunittest.Settings(t, proveWith))
}

func (a *authTLS) proveOn(t *testing.T, issued tlstest.Issued, verify bool, configure ...func(*server.Options)) proved {
	t.Helper()
	cluster := a.start(t, issued, verify, configure...)
	options := a.options(cluster.URLs()[0])
	return proved{
		err:     a.proveDialled(t, options, options),
		reached: hostOf(t, cluster.URLs()[0]),
	}
}

func (a *authTLS) proveOnURL(t *testing.T, scheme, host string, configure ...func(*server.Options)) proved {
	t.Helper()
	cluster := a.start(t, a.server, verified, configure...)
	options := a.options(urlOf(t, scheme, host, cluster))
	return proved{
		err:     a.proveDialled(t, options, options),
		reached: hostOf(t, cluster.URLs()[0]),
	}
}

func (a *authTLS) proveReachedNodeBehindAnotherURL(t *testing.T) proved {
	t.Helper()
	reached := a.start(t, a.dnsOnly, untrusted, passwordUserAsNoAuth(roleSubject))
	other := a.start(t, a.server, verified, mappedRole)
	dialled := a.options(urlOf(t, tlsScheme, localName, reached))
	return proved{
		err:     a.proveDialled(t, dialled, a.options(urlOf(t, tlsScheme, localName, other))),
		reached: hostOf(t, reached.URLs()[0]),
	}
}

func (a *authTLS) proveAdmittedBehindAnotherURL(t *testing.T) proved {
	t.Helper()
	linked := a.start(t, a.server, verified, mappedRole)
	admitting := a.start(t, a.server, untrusted, passwordUserAsNoAuth(roleSubject))
	dialled := a.options(linked.URLs()[0])
	return proved{
		err:     a.proveDialled(t, dialled, a.options(linked.URLs()[0], admitting.URLs()[0])),
		reached: hostOf(t, admitting.URLs()[0]),
	}
}

func (a *authTLS) proveRawLink(t *testing.T, scheme, host string, settings ...nats.Option) proved {
	t.Helper()
	cluster := a.start(t, a.server, untrusted, appWithoutNoAuth, allowNonTLS)
	settings = append(settings, nats.UserInfo(appUser, appPassword))
	nc, err := nats.Connect(urlOf(t, scheme, host, cluster), settings...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	return proved{
		err: natsjs.ProveLink(t.Context(), &natsjs.Link{
			Role: publishLink,
			NATS: nc,
		}),
		reached: hostOf(t, cluster.URLs()[0]),
	}
}

func (a *authTLS) proveClosedLink(t *testing.T) proved {
	t.Helper()
	cluster := a.start(t, a.server, verified, mappedRole)
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, a.options(cluster.URLs()[0])))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	natsunittest.Close(t, conn)
	return proved{
		err: natsjs.ProveLink(t.Context(), &natsjs.Link{
			Role: publishLink,
			NATS: conn.Publish.NATS,
		}),
		reached: hostOf(t, cluster.URLs()[0]),
	}
}

func (a *authTLS) proveReconnectedLink(t *testing.T) proved {
	t.Helper()
	cluster := a.start(t, a.server, verified, mappedRole)
	options := a.options(cluster.URLs()[0])
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer natsunittest.Close(t, conn)
	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "every link reconnected", func() bool {
		return allReconnectedOnce(conn)
	})
	err = natsjs.ProveAuth(t.Context(), conn, natsunittest.Settings(t, options))
	varz, varzErr := cluster.Servers[0].Varz(nil)
	if varzErr != nil {
		t.Fatalf("varz: %v", varzErr)
	}
	if diff := cmp.Diff(int64(len(conn.Links())), int64(varz.TotalConnections)); diff != "" {
		t.Errorf("connections after the restart, no stripped dial (-want +got):\n%s", diff)
	}
	return proved{
		err:     err,
		reached: hostOf(t, cluster.URLs()[0]),
	}
}

func (a *authTLS) proveWithoutSystemAccount(t *testing.T) proved {
	t.Helper()
	serveTLS := natsjstest.ServeTLS(t, a.authority, a.server, verified)
	raw := natsjstest.StartWithoutJetStream(t, serveTLS, mappedRole, noSystemAccount)
	options := a.options(raw)
	return proved{
		err:     a.proveDialled(t, options, options),
		reached: hostOf(t, raw),
	}
}

func allReconnectedOnce(conn *natsjs.Conn) bool {
	for _, link := range conn.Links() {
		if link.NATS.Stats().Reconnects != 1 || !link.NATS.IsConnected() {
			return false
		}
	}
	return true
}

func textOf(got proved, nkey string) string {
	if got.err == nil {
		return ""
	}
	return strings.NewReplacer(got.reached, reachedMark, nkey, nkeyMark).Replace(got.err.Error())
}

func TestProveAuthOnTLSConfigs(t *testing.T) {
	fixture := newAuthTLS(t)
	type args struct {
		prove func(t *testing.T, a *authTLS) proved
	}
	type want struct {
		text string
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "A: no verify, a password user as no_auth_user is not the certificate",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, untrusted, passwordUserAsNoAuth(appUser))
				},
			},
			want: want{
				text: proveAuthPrefix + `publish: user "app", ` + roleNames + natsjs.ErrIdentityNotMapped.Error(),
			},
			wantErr: natsjs.ErrIdentityNotMapped,
		},
		{
			name: "A': no verify, the certificate subject as no_auth_user admits a certless dial to the reached node",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, untrusted, passwordUserAsNoAuth(roleSubject))
				},
			},
			want: want{
				text: proveAuthPrefix + "node nats://<X>: " + natsjs.ErrAnonymousAdmitted.Error(),
			},
			wantErr: natsjs.ErrAnonymousAdmitted,
		},
		{
			name: "A'-reached: the reached node is dialled even when the URLs lead to a mapped server",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveReachedNodeBehindAnotherURL(t)
				},
			},
			want: want{
				text: proveAuthPrefix + "node nats://<X>: " + natsjs.ErrAnonymousAdmitted.Error(),
			},
			wantErr: natsjs.ErrAnonymousAdmitted,
		},
		{
			name: "A'-url: a configured URL that admits a certless dial fails while the links' node refuses it",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveAdmittedBehindAnotherURL(t)
				},
			},
			want: want{
				text: proveAuthPrefix + "<X>: " + natsjs.ErrAnonymousAdmitted.Error(),
			},
			wantErr: natsjs.ErrAnonymousAdmitted,
		},
		{
			name: "B: verify without map, a password user as no_auth_user is not the certificate",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, verified, passwordUserAsNoAuth(appUser))
				},
			},
			want: want{
				text: proveAuthPrefix + `publish: user "app", ` + roleNames + natsjs.ErrIdentityNotMapped.Error(),
			},
			wantErr: natsjs.ErrIdentityNotMapped,
		},
		{
			name: "B': verify without map, the subject as no_auth_user passes: any CA certificate lands as the role",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, verified, passwordUserAsNoAuth(roleSubject))
				},
			},
		},
		{
			name: "C: verify_and_map with an nkey no_auth_user lands on the nkey",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, verified, mappedRole, nkeyAsNoAuth(a.nkey))
				},
			},
			want: want{
				text: proveAuthPrefix + `publish: user "<nkey>", ` + roleNames + natsjs.ErrIdentityNotMapped.Error(),
			},
			wantErr: natsjs.ErrIdentityNotMapped,
		},
		{
			name: "D: verify_and_map with the subject user only passes",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, verified, mappedRole)
				},
			},
		},
		{
			name: "D': verify without users does not require auth",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOn(t, a.server, verified)
				},
			},
			want: want{
				text: proveAuthPrefix + "publish: " + anonymousText,
			},
			wantErr: natsjs.ErrAnonymousAdmitted,
		},
		{
			name: "E: allow_non_tls behind a localhost URL",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOnURL(t, tlsScheme, localName, mappedRole, allowNonTLS)
				},
			},
			want: want{
				text: proveAuthPrefix + "publish: " + plaintextText,
			},
			wantErr: natsjs.ErrPlaintextAllowed,
		},
		{
			name: "E': allow_non_tls behind a loopback URL",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveOnURL(t, tlsScheme, porttest.LoopbackHost, mappedRole, allowNonTLS)
				},
			},
			want: want{
				text: proveAuthPrefix + "publish: " + natsjs.ErrPlaintextAllowed.Error(),
			},
			wantErr: natsjs.ErrPlaintextAllowed,
		},
		{
			name: "E'': a TLS link trusted without a CA file still sees allow_non_tls",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveRawLink(t, tlsScheme, localName, nats.Secure(&tls.Config{
						RootCAs:    a.authority.Pool(),
						MinVersion: tls.VersionTLS12,
					}))
				},
			},
			want: want{
				text: natsjs.ErrPlaintextAllowed.Error(),
			},
			wantErr: natsjs.ErrPlaintextAllowed,
		},
		{
			name: "E''-plain: a plaintext link skips the TLS check",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveRawLink(t, plainScheme, porttest.LoopbackHost)
				},
			},
		},
		{
			name: "a closed link is unresolved, not a sentinel",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveClosedLink(t)
				},
			},
			want: want{
				text: "read link transport: " + nats.ErrDisconnected.Error(),
			},
			wantErr: nats.ErrDisconnected,
		},
		{
			name: "a reconnected link is unresolved and sends no stripped dial",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveReconnectedLink(t)
				},
			},
			want: want{
				text: proveAuthPrefix + "publish: the link reconnected before its node was read",
			},
		},
		{
			name: "F: no system account",
			args: args{
				prove: func(t *testing.T, a *authTLS) proved {
					return a.proveWithoutSystemAccount(t)
				},
			},
			want: want{
				text: proveAuthPrefix + "publish: request $SYS.REQ.USER.INFO: " + natsjs.ErrNoSystemAccount.Error(),
			},
			wantErr: natsjs.ErrNoSystemAccount,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.args.prove(t, fixture)
			if tt.wantErr != nil && !errors.Is(got.err, tt.wantErr) {
				t.Fatalf("prove = %v, want %v", got.err, tt.wantErr)
			}
			proof := want{
				text: textOf(got, fixture.nkey),
			}
			if diff := cmp.Diff(tt.want, proof, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("prove (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAStrangerCertificateIsRefusedOnAMappedServer(t *testing.T) {
	fixture := newAuthTLS(t)
	cluster := fixture.start(t, fixture.server, verified, mappedRole)
	options := fixture.options(cluster.URLs()[0])
	options.TLSCertFile = fixture.stranger.CertFile
	options.TLSKeyFile = fixture.stranger.KeyFile

	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))
	if conn != nil {
		natsunittest.Close(t, conn)
	}

	if !errors.Is(err, nats.ErrAuthorization) {
		t.Errorf("Dial with a stranger certificate = %v, want %v", err, nats.ErrAuthorization)
	}
}

func TestAPlaintextClientIsAnsweredWhenTLSIsOptional(t *testing.T) {
	fixture := newAuthTLS(t)
	cluster := fixture.start(t, fixture.server, verified, mappedRole, allowNonTLS)
	conn, err := new(net.Dialer).DialContext(t.Context(), "tcp", hostOf(t, cluster.URLs()[0]))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer closeTCP(t, conn)
	reader := bufio.NewReader(conn)
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatalf("read INFO: %v", err)
	}
	if _, err := conn.Write([]byte(verbose)); err != nil {
		t.Fatalf("send CONNECT: %v", err)
	}

	answer, err := reader.ReadString('\n')

	if err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	if diff := cmp.Diff(refusedPlainly, answer); diff != "" {
		t.Errorf("plaintext answer (-want +got):\n%s", diff)
	}
}

func closeTCP(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
}

func TestCertificateNamesListEverySANThenTheSubject(t *testing.T) {
	fixture := newAuthTLS(t)
	issued := fixture.authority.IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName:         roleCommonName,
			OrganizationalUnit: []string{roleUnit},
			Organization:       []string{roleOrganization},
		},
		Usage:    x509.ExtKeyUsageClientAuth,
		DNSNames: []string{"role.ops.acme"},
		Emails:   []string{"role@acme.example"},
		URIs: []*url.URL{
			{
				Scheme: "spiffe",
				Host:   "acme",
				Path:   "/ops/role",
			},
		},
	})
	leaf := leafOf(t, issued)

	got := natsjs.CertificateNames(leaf)

	want := []string{"role@acme.example", "role.ops.acme", "spiffe://acme/ops/role", roleSubject}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("names (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(roleSubject, leaf.Subject.ToRDNSequence().String()); diff != "" {
		t.Errorf("subject (-want +got):\n%s", diff)
	}
}

func TestTheMappedUserIsTheCertificateSubject(t *testing.T) {
	fixture := newAuthTLS(t)
	cluster := fixture.start(t, fixture.server, verified, mappedRole)
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, fixture.options(cluster.URLs()[0])))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer natsunittest.Close(t, conn)
	ctx, cancel := context.WithTimeout(t.Context(), connectTimeout)
	defer cancel()

	reply, err := conn.Publish.NATS.RequestWithContext(ctx, natsjs.UserInfoSubject, nil)

	if err != nil {
		t.Fatalf("user info: %v", err)
	}
	if !strings.Contains(string(reply.Data), `"user":"`+roleSubject+`"`) {
		t.Errorf("user info = %s, want the user %q", reply.Data, roleSubject)
	}
}

func TestEveryReachedNodeIsDialledWithoutIdentityOnce(t *testing.T) {
	fixture := newAuthTLS(t)
	cluster := fixture.start(t, fixture.server, verified, mappedRole)
	options := fixture.options(cluster.URLs()[0])
	conn, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer natsunittest.Close(t, conn)
	before, err := cluster.Servers[0].Varz(nil)
	if err != nil {
		t.Fatalf("varz: %v", err)
	}

	if err := natsjs.ProveAuth(t.Context(), conn, natsunittest.Settings(t, options)); err != nil {
		t.Fatalf("ProveAuth: %v", err)
	}

	after, err := cluster.Servers[0].Varz(nil)
	if err != nil {
		t.Fatalf("varz: %v", err)
	}
	const strippedTargets = 2
	const withCertlessProbes = 2 * strippedTargets
	dials := after.TotalConnections - before.TotalConnections
	if dials < strippedTargets || dials > withCertlessProbes {
		t.Errorf("stripped dials = %d, want %d, up to %d on lost verdicts", dials, strippedTargets, withCertlessProbes)
	}
}

func TestARefusedCheckedDialLeavesNoConnectionOpen(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)

	settings := natsunittest.Settings(t, optionsFor(t, cluster.URLs()))
	_, err := natsjs.DialChecked(t.Context(), settings, func(natsjs.ProbeScope) []natsjs.ProbeTarget {
		return nil
	})

	if !errors.Is(err, natsjs.ErrAnonymousAdmitted) {
		t.Fatalf("DialChecked = %v, want %v", err, natsjs.ErrAnonymousAdmitted)
	}
	waittest.Eventually(t, "no client left on the server", func() bool {
		connz, err := cluster.Servers[0].Connz(&server.ConnzOptions{})
		return err == nil && connz.NumConns == 0
	})
}
