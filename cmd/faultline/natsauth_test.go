package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/conntest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	defaultMaxPayload = 1 << 20
	noAuthAppUser     = "app"
	noAuthAppPassword = "pw"
	systemAccountName = "SYS"
	readyWithin       = natsjs.RetryFirst*6/5 + natsjs.ProbeBudget
	clientVerified    = true
	clientUnverified  = false
	probeBudgetMargin = time.Second
)

type mappedNATS struct {
	*natsjstest.Mapped
	role        tlstest.Issued
	provisioner tlstest.Issued
}

func newMappedNATS(t *testing.T) *mappedNATS {
	t.Helper()
	mapped := natsjstest.NewMapped(t)
	return &mappedNATS{
		Mapped:      mapped,
		role:        mapped.Client(t, rights.ProcessorName),
		provisioner: mapped.Client(t, rights.ProvisionerName),
	}
}

func mappedUsers(options *server.Options) {
	natsjstest.MappedUsers(rightstest.MappedUser(rights.ProcessorName), rightstest.MappedUser(rights.ProvisionerName))(options)
}

func appAsNoAuth(options *server.Options) {
	options.Users = []*server.User{
		{
			Username:    noAuthAppUser,
			Password:    noAuthAppPassword,
			Permissions: rightstest.Permissions(rights.ProcessorName),
		},
	}
	options.NoAuthUser = noAuthAppUser
}

func withoutSystemAccount(options *server.Options) {
	options.NoSystemAccount = true
}

func systemAccountOnly(options *server.Options) {
	options.SystemAccount = systemAccountName
	options.Accounts = []*server.Account{
		server.NewAccount(systemAccountName),
	}
}

func plaintextAllowed(options *server.Options) {
	options.AllowNonTLS = true
}

func (m *mappedNATS) setup(t *testing.T, urls ...string) *natsConfig {
	t.Helper()
	cfg := natsSetup(t, rights.ProcessorName, urls...)
	cfg.CredsFile = ""
	cfg.TLSCAFile = m.Authority.CAFile
	cfg.TLS = tlsPair{
		CertFile: m.role.CertFile,
		KeyFile:  m.role.KeyFile,
	}
	cfg.Identity = natsjs.Identity{
		CertificateNames: natsjs.CertificateNames(natsjstest.Leaf(t, m.role)),
	}
	return cfg
}

func (m *mappedNATS) values(t *testing.T, base map[string]string, user string, issued tlstest.Issued) map[string]string {
	t.Helper()
	values := withIdentity(t, base, user)
	delete(values, envNATSCredsFile)
	values[envNATSTLSCAFile] = m.Authority.CAFile
	values[envNATSTLSCertFile] = issued.CertFile
	values[envNATSTLSKeyFile] = issued.KeyFile
	return values
}

type connOutcome struct {
	Code   rolestack.ExitCode
	Served bool
	Lines  []map[string]any
}

func runConnOnly(t *testing.T, cfg *natsConfig, event string, keys ...string) connOutcome {
	t.Helper()
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := conntest.ConnOnly(t, cfg.connOptions(clock.System{}, nil), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "the start ended or served", func() bool {
		return len(done) > 0 || life.Served()
	})
	served := life.Served()
	if served {
		notify.Send()
	}
	return connOutcome{
		Code:   <-done,
		Served: served,
		Lines:  logtest.Picked(logs.All(t, event), keys...),
	}
}

func TestACertificateRoleProvesTheServerMapsIt(t *testing.T) {
	type args struct {
		setup func(t *testing.T, mapped *mappedNATS) *natsConfig
		event string
	}
	tests := []struct {
		name    string
		args    args
		want    connOutcome
		wantErr error
	}{
		{
			name: "A: no verify and a password user as no_auth_user exits 2, identity not mapped",
			args: args{
				setup: func(t *testing.T, mapped *mappedNATS) *natsConfig {
					return mapped.setup(t, mapped.Start(t, clientUnverified, appAsNoAuth))
				},
				event: eventAuthNotRequired,
			},
			want: connOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level":  logtest.LevelError,
						"stage":  connectingStage,
						"at":     "publish",
						"reason": reasonIdentityNotMapped,
						"hint":   hintIdentityNotMapped,
					},
				},
			},
		},
		{
			name: "D': verify without users exits 2, anonymous admitted",
			args: args{
				setup: func(t *testing.T, mapped *mappedNATS) *natsConfig {
					return mapped.setup(t, mapped.Start(t, clientVerified))
				},
				event: eventAuthNotRequired,
			},
			want: connOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level":  logtest.LevelError,
						"stage":  connectingStage,
						"at":     "publish",
						"reason": reasonAnonymousAdmitted,
						"hint":   hintAnonymousAdmitted,
					},
				},
			},
		},
		{
			name: "F: no system account exits 2, system account missing",
			args: args{
				setup: func(t *testing.T, mapped *mappedNATS) *natsConfig {
					return mapped.setup(t, mapped.StartWithoutJetStream(t, mappedUsers, withoutSystemAccount))
				},
				event: eventAuthNotRequired,
			},
			want: connOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level":  logtest.LevelError,
						"stage":  connectingStage,
						"at":     "publish",
						"reason": reasonSystemAccountMissing,
						"hint":   hintSystemAccountMissing,
					},
				},
			},
		},
		{
			name: "a mapped certificate with an inbox prefix outside its rights exits 2, inbox prefix denied",
			args: args{
				setup: func(t *testing.T, mapped *mappedNATS) *natsConfig {
					cfg := mapped.setup(t, mapped.Start(t, clientVerified, mappedUsers))
					cfg.InboxPrefix = natsjs.RoleInboxPrefix(rights.IngesterName)
					return cfg
				},
				event: eventInboxPrefixDenied,
			},
			want: connOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"stage": connectingStage,
						"at":    "publish",
						"hint":  hintInboxPrefixDenied,
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.args.setup(t, newMappedNATS(t))

			got := runConnOnly(t, cfg, tt.args.event, "level", "stage", "at", "reason", "hint")

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAClosedSecondURLLeavesTheIdentityUnresolved(t *testing.T) {
	type args struct {
		setup func(t *testing.T, refused string) *natsConfig
	}
	tests := []struct {
		name    string
		args    args
		want    connOutcome
		wantErr error
	}{
		{
			name: "creds",
			args: args{
				setup: func(t *testing.T, refused string) *natsConfig {
					return natsSetup(t, rights.ProcessorName, startNATS(t, singleNATSNode).URLs()[0], refused)
				},
			},
		},
		{
			name: "a mapped certificate",
			args: args{
				setup: func(t *testing.T, refused string) *natsConfig {
					mapped := newMappedNATS(t)
					return mapped.setup(t, mapped.Start(t, clientVerified, mappedUsers), refused)
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			refused := natsjstest.RefusedURL(t)

			got := runConnOnly(t, tt.args.setup(t, refused), eventAuthProbeUnresolved, "level", "stage", "error")

			difftest.Assert(t, "outcome", connOutcome{
				Code: rolestack.ExitFailure,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"stage": connectingStage,
						"error": authProofPrefix + hostPort(t, refused) +
							": dial without identity: nats: no servers available for connection",
					},
				},
			}, got)
		})
	}
}

func TestAMappedCertificateWithRoleRightsServesAndIsReady(t *testing.T) {
	mapped := newMappedNATS(t)
	url := mapped.Start(t, clientVerified, mappedUsers)
	base := processorEnvironment(t, map[string]string{
		envNATSURL: url,
		envAPIAddr: porttest.Free(t),
	})
	provisioning := mapped.values(t, base, rights.ProvisionerName, mapped.provisioner)
	if got := provisionWithValues(provisioning); got.Code != exitOK {
		t.Fatalf("provision = %d, want %d:\n%s", got.Code, exitOK, got.Stderr)
	}
	setup, err := loadProcessor(processOf(mapped.values(t, base, rights.ProcessorName, mapped.role)), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	stack := rolestacktest.With(stackOf(t)(processorStack(&setup, life, logtest.Logger(logs))), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	waittest.Eventually(t, "serving", life.Served)

	difftest.Assert(t, "readyz", 200, statusOf(t, setup.Config.APIAddr, readyPath))
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
}

func TestEveryRoleRefusesAServerThatAdmitsAnonymous(t *testing.T) {
	type args struct {
		url func(t *testing.T) string
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "a server without auth",
			args: args{
				url: func(t *testing.T) string {
					return natsjstest.Start(t, singleNATSNode).URLs()[0]
				},
			},
			want: reasonAnonymousAdmitted,
		},
		{
			name: "users with a no_auth_user",
			args: args{
				url: func(t *testing.T) string {
					return natsjstest.Start(t, singleNATSNode, appAsNoAuth).URLs()[0]
				},
			},
			want: reasonAnonymousAdmitted,
		},
		{
			name: "a system account only",
			args: args{
				url: func(t *testing.T) string {
					return natsjstest.Start(t, singleNATSNode, systemAccountOnly).URLs()[0]
				},
			},
			want: reasonAnonymousAdmitted,
		},
	}
	for _, tt := range tests {
		for _, role := range roleLoaders() {
			t.Run(tt.name+" "+role.name, func(t *testing.T) {
				values := anonymousRoleValues(t, tt.args.url(t))

				assertRefused(t, role.name, values, `"reason":"`+tt.want+`"`)
			})
		}
	}
}

func anonymousRoleValues(t *testing.T, url string) map[string]string {
	t.Helper()
	return processorEnvironment(t, map[string]string{
		envNATSURL:  url,
		envAPIAddr:  porttest.Free(t),
		envOTLPAddr: porttest.Free(t),
	})
}

func TestEveryRoleRefusesAServerThatAllowsPlaintext(t *testing.T) {
	for _, role := range roleLoaders() {
		t.Run(role.name, func(t *testing.T) {
			mapped := newMappedNATS(t)
			cluster := natsjstest.Start(t, singleNATSNode,
				natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, clientVerified), appAsNoAuth, plaintextAllowed)
			base := anonymousRoleValues(t, localhostURLOf(t, cluster.URLs()[0]))
			values := mapped.values(t, base, rights.ProcessorName, mapped.role)

			assertRefused(t, role.name, values, `"reason":"`+reasonPlaintextAllowed+`"`)
			assertRefused(t, role.name, values, `"hint":"`+hintPlaintextAllowed+`"`)
		})
	}
}

func localhostURLOf(t *testing.T, raw string) string {
	t.Helper()
	_, port, found := strings.Cut(hostPort(t, raw), ":")
	if !found {
		t.Fatalf("no port in %s", raw)
	}
	return tlsScheme + "://localhost:" + port
}

func TestAnUnansweredReprobeAfterAReconnectIsRetriedToReady(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	var dropNext atomic.Bool
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if !strings.HasPrefix(f.Subject, streamAPIPrefix) || !dropNext.CompareAndSwap(true, false) {
			return natsjstest.Forward()
		}
		return natsjstest.Drop()
	})
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	current, _ := connsOf(t)(connLayer(
		probedSetup(t, proxy.URL()),
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		life,
		logtest.Logger(logs),
	))
	done := rolestacktest.Start(t, rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{current},
	}, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	difftest.Assert(t, "ready before the reconnect", true, current.Ready())

	dropNext.Store(true)
	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "the unanswered re-probe", func() bool {
		return !current.Ready()
	})
	waittest.EventuallyWithin(t, "ready again", readyWithin, current.Ready)

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
}

func silencedUserInfo(t *testing.T) *natsConfig {
	t.Helper()
	mapped := newMappedNATS(t)
	return mapped.setup(t, mapped.Start(t, clientVerified, mappedUsers, natsjstest.UserInfoDeniedFor(rights.ProcessorName)))
}

func TestAnUnansweredUserInfoEndsTheStartWithinTheProbeBudget(t *testing.T) {
	cfg := silencedUserInfo(t)
	began := time.Now()

	got := runConnOnly(t, cfg, eventAuthProbeUnresolved, "level", "stage", "error")

	difftest.Assert(t, "outcome", connOutcome{
		Code: rolestack.ExitFailure,
		Lines: []map[string]any{
			{
				"level": logtest.LevelError,
				"stage": connectingStage,
				"error": authProofPrefix + "publish: request " + userInfoRequest + ": " + context.DeadlineExceeded.Error(),
			},
		},
	}, got)
	if elapsed := time.Since(began); elapsed >= natsjs.ProbeBudget+probeBudgetMargin {
		t.Errorf("the start ended after %v, want within %v", elapsed, natsjs.ProbeBudget+probeBudgetMargin)
	}
}

func TestAStopDuringTheAuthProbeIsTheStopNotTheProbe(t *testing.T) {
	type args struct {
		stopped bool
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr error
	}{
		{
			name: "a stopped start reports the stop",
			args: args{
				stopped: true,
			},
			want:    natsexit.StageDial + ": " + authProofPrefix + context.Canceled.Error(),
			wantErr: context.Canceled,
		},
		{
			name: "a running start reports the probe",
			want: natsexit.StageDial + ": " + authProofPrefix + "publish: request " + userInfoRequest + ": " +
				context.DeadlineExceeded.Error(),
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.args.stopped {
				stop := time.AfterFunc(natsjs.ProbeBudget/2, cancel)
				defer stop.Stop()
			}
			logs := &logtest.Buffer{}
			setup := silencedUserInfo(t)
			_, unit := connsOf(t)(connLayer(
				setup,
				rights.ProcessorName,
				natsunit.PartitionWrites(),
				clock.System{},
				rolestack.NewLifecycle(logtest.Logger(logs)),
				logtest.Logger(logs),
			))

			err := unit.Start(ctx, rolestacktest.Idle())
			stopErr := unit.Stop(context.WithoutCancel(ctx))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("start = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("start (-want +got):\n%s", diff)
			}
			if stopErr != nil {
				t.Errorf("stop = %v, want nil", stopErr)
			}
		})
	}
}

func TestTheIdentityIsTheCertificateOnlyWithoutCreds(t *testing.T) {
	role := tlstest.NewAuthority(t).IssueFor(t, tlstest.Request{
		Subject: pkix.Name{
			CommonName: "processor",
		},
		Usage: x509.ExtKeyUsageClientAuth,
	})
	pair, err := tls.LoadX509KeyPair(role.CertFile, role.KeyFile)
	if err != nil {
		t.Fatalf("load %s: %v", role.CertFile, err)
	}
	type args struct {
		credsFile   string
		certificate *tls.Certificate
	}
	tests := []struct {
		name    string
		args    args
		want    natsjs.Identity
		wantErr error
	}{
		{
			name: "creds alone",
			args: args{
				credsFile: "role.creds",
			},
		},
		{
			name: "creds beside a client certificate",
			args: args{
				credsFile:   "role.creds",
				certificate: &pair,
			},
		},
		{
			name: "a client certificate alone",
			args: args{
				certificate: &pair,
			},
			want: natsjs.Identity{
				CertificateNames: []string{natsjstest.SubjectName(rights.ProcessorName)},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := identityOf(tt.args.credsFile, tt.args.certificate)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("identity (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAServerBelowTheRecordLimitIsAConfigError(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T, url string) []map[string]any
		want []map[string]any
	}{
		{
			name: "provision",
			args: func(t *testing.T, url string) []map[string]any {
				values := credsValues(t, url, rights.ProvisionerName, nil)
				got := provisionReport(t, values, eventPayloadLimit, "hint")
				return []map[string]any{
					{
						"code":   got.Code,
						"report": got.Report,
					},
				}
			},
			want: []map[string]any{
				{
					"code":   exitConfig,
					"report": logtest.LevelError + " " + hintMaxPayload + "\n",
				},
			},
		},
		{
			name: "a role",
			args: func(t *testing.T, url string) []map[string]any {
				got := runConnOnly(t, natsSetup(t, rights.ProcessorName, url), eventPayloadLimit, "level", "hint")
				return append(got.Lines, map[string]any{
					"code": int(got.Code),
				})
			},
			want: []map[string]any{
				{
					"level": logtest.LevelError,
					"hint":  hintMaxPayload,
				},
				{
					"code": exitConfig,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := startNATS(t, singleNATSNode, func(options *server.Options) {
				options.MaxPayload = defaultMaxPayload
			}).URLs()[0]

			difftest.Assert(t, "outcome", tt.want, tt.args(t, url))
		})
	}
}
