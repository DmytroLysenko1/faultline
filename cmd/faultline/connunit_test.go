package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/conntest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
)

const (
	testConnectTimeout = time.Second
	natsUser           = "faultline"
	natsPassword       = "secret"
	missingNATSHost    = "nats://faultline-missing.invalid:4222"
	waitedFakeTime     = 61 * time.Second
	badCredentialRuns  = 5
	singleNATSNode     = 1
	unknownRoleName    = "admin"
	threeNATSNodes     = 3
	linksPerConn       = 3
	refusedAdvertised  = "127.0.0.1:1"
	connectingStage    = "conn/dial"
	connLayerName      = "conn"
	stopRaceRounds     = 200
)

func hostPort(t *testing.T, raw string) string {
	t.Helper()
	return natsjstest.HostPort(t, raw)
}

func authCluster(t *testing.T, nodes int, advertise string) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, nodes, passwordAuth, func(options *server.Options) {
		options.ClientAdvertise = advertise
	})
}

func passwordAuth(options *server.Options) {
	options.Username = natsUser
	options.Password = natsPassword
}

func TestBadCredentialsBehindAnotherFailingServerExitOne(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T) []string
		runs int
	}{
		{
			name: "a refused second url",
			args: func(t *testing.T) []string { return []string{natsjstest.RefusedURL(t)} },
			runs: badCredentialRuns,
		},
		{
			name: "a second url that closes at once",
			args: func(t *testing.T) []string { return []string{natsjstest.ClosingEndpoint(t).URL} },
			runs: badCredentialRuns,
		},
		{
			name: "a silent second url",
			args: func(t *testing.T) []string { return []string{natsjstest.SilentEndpoint(t).URL} },
			runs: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			urls := append([]string{authCluster(t, singleNATSNode, "").URLs()[0]}, tt.args(t)...)
			for range tt.runs {
				assertBadCredentialsExitOne(t, natsSetup(t, rights.IngesterName, urls...))
			}
		})
	}
	t.Run("a second url that does not resolve", func(t *testing.T) {
		mapped := newMappedNATS(t)
		serveTLS := natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, clientUnverified)
		cluster := natsjstest.Start(t, singleNATSNode, serveTLS, passwordAuth)
		cfg := natsSetup(t, rights.IngesterName, cluster.URLs()[0], missingNATSHost)
		cfg.TLSCAFile = mapped.Authority.CAFile
		for range badCredentialRuns {
			assertBadCredentialsExitOne(t, cfg)
		}
	})
	t.Run("one url whose neighbour advertises an unreachable address", func(t *testing.T) {
		cluster := authCluster(t, threeNATSNodes, refusedAdvertised)
		assertBadCredentialsExitOne(t, natsSetup(t, rights.IngesterName, cluster.URLs()[0]))
	})
}

func assertBadCredentialsExitOne(t *testing.T, cfg *natsConfig) {
	t.Helper()
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := conntest.ConnOnly(t, cfg.connOptions(clock.System{}, nil), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", connectingStage, failed["stage"])
	if message, _ := failed["error"].(string); !strings.Contains(strings.ToLower(message), "authorization violation") {
		t.Errorf("start_failed error = %q, want the authorization violation", message)
	}
	logtest.AssertErrors(t, logs, rolestack.EventStartFailed)
}

func TestTheConnLayerKeepsASignalDuringItsWait(t *testing.T) {
	refused := natsjstest.RefusedURL(t)
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		setup := natsSetup(t, rights.IngesterName, refused)
		logger := logtest.Logger(logs)
		current, _ := connsOf(t)(connLayer(
			setup,
			rights.IngesterName,
			natsunit.JournalWrites(),
			clock.System{},
			rolestack.NewLifecycle(logger),
			logger,
		))
		view := rolestacktest.Idle()
		ctx, cancel := context.WithCancelCause(t.Context())
		started := make(chan error, 1)
		go func() {
			started <- current.Unit.Start(ctx, view)
		}()
		time.Sleep(waitedFakeTime)
		synctest.Wait()

		cancel(signaltest.ErrSignal)

		err := <-started
		seen := &rolestack.Observed{
			Err:    err,
			Stage:  connLayerName,
			Cause:  signaltest.ErrSignal,
			Signal: signaltest.ErrSignal,
		}
		if code := outcomeOf(seen).Code; !errors.Is(err, context.Canceled) || code != rolestack.ExitOK {
			t.Errorf("start = %v (code %d), want the cancel and code %d", err, code, exitOK)
		}
		if err := current.Unit.Stop(t.Context()); err != nil {
			t.Errorf("stop = %v, want nil", err)
		}
	})
}
