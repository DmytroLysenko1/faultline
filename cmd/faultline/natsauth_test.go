package main

import (
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const eventPayloadLimit = "nats.payload_limit"

const (
	defaultMaxPayload = 1 << 20
	clientVerified    = true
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

func (m *mappedNATS) values(t *testing.T, base map[string]string, user string, issued tlstest.Issued) map[string]string {
	t.Helper()
	values := withIdentity(t, base, user)
	delete(values, envNATSCredsFile)
	values[envNATSTLSCAFile] = m.Authority.CAFile
	values[envNATSTLSCertFile] = issued.CertFile
	values[envNATSTLSKeyFile] = issued.KeyFile
	return values
}

func TestAMappedCertificateWithRoleRightsServesAndIsReady(t *testing.T) {
	mapped := newMappedNATS(t)
	url := mapped.Start(t, clientVerified, rightstest.MappedRoles)
	base := processorEnvironment(t, map[string]string{
		envNATSURL: url,
		envAPIAddr: porttest.Loopback,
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

	difftest.Assert(t, "readyz", 200, statusOf(t, apiAddressOf(t, logs), connectapi.ReadyPath))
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
					return natsjstest.Start(t, singleNATSNode, rightstest.AppAsNoAuth).URLs()[0]
				},
			},
			want: reasonAnonymousAdmitted,
		},
		{
			name: "a system account only",
			args: args{
				url: func(t *testing.T) string {
					return natsjstest.Start(t, singleNATSNode, rightstest.SystemAccountOnly).URLs()[0]
				},
			},
			want: reasonAnonymousAdmitted,
		},
	}
	for _, tt := range tests {
		for _, role := range roleLoaders() {
			t.Run(tt.name+" "+role.name, func(t *testing.T) {
				values := anonymousRoleValues(t, tt.args.url(t))

				assertRefusedWithTheReason(t, role.name, values, tt.want)
			})
		}
	}
}

type reasonRefusal struct {
	Code   int
	Errors []map[string]any
}

func assertRefusedWithTheReason(t *testing.T, command string, values map[string]string, want string) {
	t.Helper()
	logs := &logtest.Buffer{}
	code := realMain(refusalProcess(t, command, values, logs))
	difftest.Assert(t, "refusal", reasonRefusal{
		Code: exitConfig,
		Errors: []map[string]any{
			{
				"reason": want,
			},
		},
	}, reasonRefusal{
		Code:   code,
		Errors: logtest.Picked(logtest.ErrorLines(t, logs), "reason"),
	})
}

func anonymousRoleValues(t *testing.T, url string) map[string]string {
	t.Helper()
	return processorEnvironment(t, map[string]string{
		envNATSURL:      url,
		envAPIAddr:      porttest.Loopback,
		envOTLPAddr:     porttest.Loopback,
		envOTLPHTTPAddr: porttest.Loopback,
	})
}

func TestEveryRoleRefusesAServerThatAllowsPlaintext(t *testing.T) {
	for _, role := range roleLoaders() {
		t.Run(role.name, func(t *testing.T) {
			mapped := newMappedNATS(t)
			serveTLS := natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, clientVerified)
			cluster := natsjstest.Start(t, singleNATSNode, serveTLS, rightstest.AppAsNoAuth, rightstest.PlaintextAllowed)
			base := anonymousRoleValues(t, localhostURLOf(t, cluster.URLs()[0]))
			values := mapped.values(t, base, rights.ProcessorName, mapped.role)

			assertRefusedWithTheReason(t, role.name, values, reasonPlaintextAllowed)
		})
	}
}

func localhostURLOf(t *testing.T, raw string) string {
	t.Helper()
	_, port, found := strings.Cut(hostPort(t, raw), ":")
	if !found {
		t.Fatalf("no port in %s", raw)
	}
	return "tls://localhost:" + port
}

func TestProvisionBelowTheRecordLimitIsAConfigError(t *testing.T) {
	url := startNATS(t, singleNATSNode, func(options *server.Options) {
		options.MaxPayload = defaultMaxPayload
	}).URLs()[0]

	got := provisionReport(t, credsValues(t, url, rights.ProvisionerName, nil), eventPayloadLimit)

	difftest.Assert(t, "outcome", commandOutcome{
		Code:    exitConfig,
		Reports: oneReport,
	}, got)
}
