package provision

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const (
	streamAPIPrefix     = "$JS.API.STREAM."
	tokenKeyPrefix      = "$KV.ingest_tokens."
	streamCreateProbe   = "$JS.API.STREAM.CREATE.zz-probe"
	testConnectTimeout  = time.Second
	probeOutlivedBudget = natsjs.ProbeBudget / 2
	spentBudget         = time.Nanosecond
	clientVerified      = true
)

type budgetArgs struct {
	config func(t *testing.T, logger *slog.Logger) *Config
	within time.Duration
}

type budgetWant struct {
	Code  rolestack.ExitCode
	Level string
	Error string
}

func TestProvisionStopsWithOneAndReportsTheTimeoutWhenItRunsOutOfItsBudget(t *testing.T) {
	tests := []struct {
		name string
		args budgetArgs
		want budgetWant
	}{
		{
			name: "a budget spent before the dial",
			args: budgetArgs{
				config: silenced(),
				within: spentBudget,
			},
			want: timedOutWith("connect to NATS: "),
		},
		{
			name: "a budget spent while the probe waits for NATS",
			args: budgetArgs{
				config: silenced(streamAPIPrefix, tokenKeyPrefix),
				within: probeOutlivedBudget,
			},
			want: timedOutWith("probe writes: "),
		},
		{
			name: "a budget spent during the deny probe",
			args: budgetArgs{
				config: silenced(tokenKeyPrefix),
				within: probeOutlivedBudget,
			},
			want: timedOutWith("probe writes: "),
		},
		{
			name: "a budget spent during the create probe",
			args: budgetArgs{
				config: silenced(streamCreateProbe),
				within: probeOutlivedBudget,
			},
			want: timedOutWith("probe stream creation: "),
		},
		{
			name: "a budget spent while NATS withholds the user info of a certificate identity",
			args: budgetArgs{
				config: certificateWithoutUserInfo,
				within: probeOutlivedBudget,
			},
			want: timedOutWith("prove NATS auth: "),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			config := tt.args.config(t, logtest.Logger(logs))

			code, refusal := runWithin(t.Context(), config, tt.args.within)

			if refusal != nil {
				t.Fatalf("refusal = %v, want none", refusal)
			}
			event := logs.Event(t, eventTimedOut)
			got := budgetWant{
				Code:  code,
				Level: fmt.Sprint(event["level"]),
				Error: fmt.Sprint(event["error"]),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome (-want +got):\n%s\n%s", diff, logs.String())
			}
		})
	}
}

func timedOutWith(step string) budgetWant {
	return budgetWant{
		Code:  rolestack.ExitFailure,
		Level: slog.LevelError.String(),
		Error: errTimedOut.Error() + ": " + step + context.DeadlineExceeded.Error(),
	}
}

func silenced(prefixes ...string) func(t *testing.T, logger *slog.Logger) *Config {
	return func(t *testing.T, logger *slog.Logger) *Config {
		t.Helper()
		cluster := natsjstest.Start(t, 1, natsjstest.WithAuth(natsjstest.NamedAuth{
			RightsOf: provisionerRights,
		}))
		proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
		proxy.Silence(prefixes...)
		return provisionerConfig(t, proxy.URL(), logger)
	}
}

func certificateWithoutUserInfo(t *testing.T, logger *slog.Logger) *Config {
	t.Helper()
	mapped := natsjstest.NewMapped(t)
	url := mapped.Start(t, clientVerified,
		natsjstest.MappedUsers(rightstest.MappedUser(rights.ProvisionerName)),
		natsjstest.UserInfoDeniedFor(rights.ProvisionerName))
	client := mapped.Client(t, rights.ProvisionerName)
	options := provisionerOptions(t, url)
	options.CredsFile = ""
	options.TLSCAFile = mapped.Authority.CAFile
	options.TLSCertFile = client.CertFile
	options.TLSKeyFile = client.KeyFile
	options.Identity = natsjs.Identity{
		CertificateNames: natsjs.CertificateNames(natsjstest.Leaf(t, client)),
	}
	return &Config{
		NATS:   natsunittest.Settings(t, options),
		Logger: logger,
	}
}

func provisionerRights(string) (natsjstest.Rights, bool) {
	return rightstest.Of(rights.ProvisionerName)
}

func provisionerConfig(t *testing.T, url string, logger *slog.Logger) *Config {
	t.Helper()
	return &Config{
		NATS:   natsunittest.Settings(t, provisionerOptions(t, url)),
		Logger: logger,
	}
}

func provisionerOptions(t *testing.T, url string) *natsjs.ConnOptions {
	t.Helper()
	return &natsjs.ConnOptions{
		URLs:           []string{url},
		CredsFile:      natsjstest.WriteCreds(t),
		Name:           rights.ProvisionerName,
		ConnectTimeout: testConnectTimeout,
		InboxPrefix:    natsjs.RoleInboxPrefix(rights.ProvisionerName),
		Clock:          clock.System{},
	}
}
