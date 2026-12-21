package natsjs_test

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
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

func hostOf(t *testing.T, raw string) string {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", raw, err)
	}
	return parsed.Host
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
	refused := natsjstest.RefusedURL(t)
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
			Host:   hostOf(t, refused),
			Reason: natsjs.DialNoServers,
		},
		{
			Host:   hostOf(t, silent),
			Reason: natsjs.DialNoNATSGreeting,
		},
		{
			Host: hostOf(t, auth),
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
	options := quickOptions(t, authServer(t), natsjstest.RefusedURL(t))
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
		options.ClientAdvertise = net.JoinHostPort(porttest.LoopbackHost, "1")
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
	options := optionsFor(t, []string{
		natsjstest.SilentEndpoint(t).URL,
		natsjstest.SilentEndpoint(t).URL,
		natsjstest.SilentEndpoint(t).URL,
	})
	ctx, cancel := context.WithCancel(t.Context())
	stop := time.AfterFunc(dialDeadline, cancel)
	defer stop.Stop()
	started := time.Now()

	report, err := natsjs.DialEach(ctx, natsunittest.Settings(t, options))

	if !errors.Is(err, ctx.Err()) || report.Failures != nil {
		t.Fatalf("DialEach = %+v, %v; want the cancel and no failures", report, err)
	}
	if took := time.Since(started); took > connectTimeout {
		t.Errorf("DialEach returned %s after a cancel at %s", took, dialDeadline)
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
	return hostOf(t, cluster.URLs()[0]), authority.CAFile
}
