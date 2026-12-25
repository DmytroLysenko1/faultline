package natsjs_test

import (
	"context"
	"crypto/x509"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	passRuns   = 20
	serverName = "nats"
)

type probed struct {
	Host   string
	Reason natsjs.DialReason
}

func probedOf(failures []natsjs.URLFailure) []probed {
	got := make([]probed, 0, len(failures))
	for _, failure := range failures {
		got = append(got, probed{
			Host:   failure.Host,
			Reason: failure.Reason,
		})
	}
	return got
}

func TestDialEachNamesEveryFailingURLByItsHost(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	refused := natsjstest.RefusedURL
	silent := natsjstest.SilentEndpoint(t).URL
	auth := authServer(t)
	options := quickOptions(t, refused, cluster.URLs()[0], silent, auth)

	report, err := natsjs.DialEach(t.Context(), natsunittest.Settings(t, options))
	failures := report.Failures
	if err != nil {
		t.Fatalf("DialEach: %v", err)
	}

	want := []probed{
		{
			Host:   natsjstest.HostPort(t, refused),
			Reason: natsjs.DialNoServers,
		},
		{
			Host:   natsjstest.HostPort(t, silent),
			Reason: natsjs.DialNoNATSGreeting,
		},
		{
			Host: natsjstest.HostPort(t, auth),
		},
	}
	if diff := cmp.Diff(want, probedOf(failures)); diff != "" {
		t.Errorf("failures (-want +got):\n%s", diff)
	}
	if !errors.Is(failures[2].Err, nats.ErrAuthorization) {
		t.Errorf("the auth failure carries %v, want the authorization violation", failures[2].Err)
	}
}

func TestDialEachSeesTheAuthFailureThatDialHides(t *testing.T) {
	options := quickOptions(t, authServer(t), natsjstest.RefusedURL)
	hidden := 0
	for range passRuns {
		_, err := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))
		if _, unreachable := natsjs.Unreachable(err); unreachable {
			hidden++
		}

		report, err := natsjs.DialEach(t.Context(), natsunittest.Settings(t, options))
		failures := report.Failures
		if err != nil {
			t.Fatalf("DialEach: %v", err)
		}

		if len(failures) != len(options.URLs) || failures[0].Reason != "" {
			t.Fatalf("DialEach = %+v, want the auth failure on the first url and the refused second", failures)
		}
	}
	t.Logf("Dial hid the auth failure behind a refused url in %d of %d runs", hidden, passRuns)
}

func TestDialEachIgnoresTheServersANeighbourAdvertises(t *testing.T) {
	cluster := natsjstest.Start(t, threeNodes, func(options *server.Options) {
		options.Username = authUser
		options.Password = authPassword
		options.ClientAdvertise = porttest.Refused
	})
	options := quickOptions(t, cluster.URLs()[0])
	_, dialErr := natsjs.Dial(t.Context(), natsunittest.Settings(t, options))
	if _, hidden := natsjs.Unreachable(dialErr); !hidden {
		t.Fatalf("Dial = %v, want the advertised neighbour to hide the auth failure behind a wait class", dialErr)
	}

	report, err := natsjs.DialEach(t.Context(), natsunittest.Settings(t, options))
	failures := report.Failures
	if err != nil {
		t.Fatalf("DialEach: %v", err)
	}

	if len(failures) != 1 || failures[0].Reason != "" || !errors.Is(failures[0].Err, nats.ErrAuthorization) {
		t.Errorf("DialEach = %+v, want only the auth failure of the one url", failures)
	}
}

func TestDialEachUsesTheSameCredentials(t *testing.T) {
	address, caFile := tlsServer(t)
	tests := []struct {
		name string
		args string
		want []probed
	}{
		{
			name: "with the operator's CA the TLS url connects",
			args: caFile,
			want: []probed{},
		},
		{
			name: "without it the url fails closed, not as a wait",
			want: []probed{
				{
					Host: address,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := quickOptions(t, "tls://"+address)
			options.TLSCAFile = tt.args

			report, err := natsjs.DialEach(t.Context(), natsunittest.Settings(t, options))
			if err != nil {
				t.Fatalf("DialEach: %v", err)
			}

			if diff := cmp.Diff(tt.want, probedOf(report.Failures)); diff != "" {
				t.Errorf("failures (-want +got):\n%s", diff)
			}
		})
	}
}

func TestDialEachStopsOnCancel(t *testing.T) {
	silent, urls := silentEndpoints(t)
	settings := natsunittest.Settings(t, patientOptionsFor(t, urls))
	ctx, cancel := context.WithCancel(t.Context())
	stop := time.AfterFunc(dialDeadline, cancel)
	defer stop.Stop()
	started := time.Now()

	report, err := natsjs.DialEach(ctx, settings)

	if !errors.Is(err, ctx.Err()) || report.Failures != nil {
		t.Fatalf("DialEach = %+v, %v; want the cancel and no failures", report, err)
	}
	if took := time.Since(started); took >= natsjstest.SettleWithin {
		t.Errorf("DialEach took %s, want the cancel to end it before one connect timeout of %s", took, natsjstest.SettleWithin)
	}
	difftest.Assert(t, "dials of the urls after the cancelled one", []int64{0, 0}, acceptedBy(silent[1:]))
}

func TestACancelledDialEndsWithoutAWait(t *testing.T) {
	settings := natsunittest.Settings(t, patientOptionsFor(t, []string{
		natsjstest.RefusedURL,
		natsjstest.RefusedOtherURL,
	}))
	tests := []struct {
		name string
		args func(ctx context.Context) error
	}{
		{
			name: "the dial of the three roles",
			args: func(ctx context.Context) error {
				_, err := natsjs.Dial(ctx, settings)
				return err
			},
		},
		{
			name: "the url pass",
			args: func(ctx context.Context) error {
				_, err := natsjs.DialEach(ctx, settings)
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				started := time.Now()

				err := tt.args(ctx)

				took := time.Since(started)
				if !errors.Is(err, context.Canceled) {
					t.Errorf("err = %v, want the cancel", err)
				}
				difftest.Assert(t, "time spent after the cancel", time.Duration(0), took)
			})
		})
	}
}

func TestDialEachRefusesSettingsNotBuilt(t *testing.T) {
	if _, err := natsjs.DialEach(t.Context(), natsjs.ConnSettings{}); !errors.Is(err, natsjs.ErrInvalidConnOptions) {
		t.Errorf("DialEach(zero settings) = %v, want ErrInvalidConnOptions", err)
	}
}

func tlsServer(t *testing.T) (string, string) {
	t.Helper()
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, serverName, x509.ExtKeyUsageServerAuth)
	cluster := natsjstest.Start(t, singleNode, natsjstest.ServeTLS(t, authority, issued, false))
	return natsjstest.HostPort(t, cluster.URLs()[0]), authority.CAFile
}
