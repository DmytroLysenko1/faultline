package natsunit_test

import (
	"crypto/rand"
	"errors"
	"math/big"
	"net"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/conntest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	singleNode           = 1
	eventUnreachable     = "nats.unreachable"
	connectingStage      = "conn/dial"
	componentConn        = "conn"
	connectionClosed     = "nats connection closed outside its stop"
	natsUser             = "faultline"
	natsPassword         = "secret"
	badCredentialRuns    = 5
	threeNodes           = 3
	clientUnverified     = false
	waitedFakeTime       = 61 * time.Second
	firstReleasedPort    = 20000
	releasedPorts        = 10000
	releasedPickAttempts = 64
	dialsUntilThePass    = int64(3)
)

func natsComingUpLateIsJoinedWithoutRestart(t *testing.T, port int) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	address := net.JoinHostPort(porttest.LoopbackHost, strconv.Itoa(port))
	role := conntest.ConnOnly(
		t,
		rightstest.ConnOptions(t, rights.IngesterName, "nats://"+address),
		life,
		logtest.Logger(logs),
	)
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	unreachable := logtest.LineWith(t, logs, eventUnreachable, "reason", "no_servers")
	waittest.Eventually(t, "the first unreachable class", unreachable)

	rightstest.StartNATS(t, singleNode, func(options *server.Options) {
		options.Port = port
	})

	waittest.Eventually(t, "serving once NATS is up", life.Served)
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "serving", "draining", "stopped"},
		rolestacktest.Timeline(t, logs))
	difftest.Assert(t, "first class", "no_servers", logs.Event(t, eventUnreachable)["reason"])
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}

func TestASilentPortIsReportedWhileWaiting(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	silent := natsjstest.SilentEndpoint(t)
	options := rightstest.ConnOptions(t, rights.IngesterName, silent.URL)
	stack := rolestacktest.With(conntest.ConnOnly(t, options, life, logtest.Logger(logs)), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)

	reported := logtest.LineWith(t, logs, eventUnreachable, "reason", "no_nats_greeting")
	waittest.Eventually(t, "the silent port reported", reported)
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	warned := logs.Event(t, eventUnreachable)
	difftest.Assert(t, "level", logtest.LevelWarn, warned["level"])
	if message, _ := warned["last_error"].(string); !strings.Contains(message, natsjstest.HostPort(t, silent.URL)) {
		t.Errorf("last_error = %q, want the silent port named", message)
	}
	difftest.Assert(t, "canceled stage", connectingStage, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "draining", "stopped"}, rolestacktest.Timeline(t, logs))
}

func TestASignalInterruptsTheURLPass(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	first, second := natsjstest.SilentEndpoint(t), natsjstest.SilentEndpoint(t)
	setup := rightstest.ConnOptions(t, rights.IngesterName, first.URL, second.URL)
	setup.ConnectTimeout = 2 * rightstest.ConnectTimeout
	role := conntest.ConnOnly(t, setup, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "the url pass begins", func() bool {
		return first.Accepted()+second.Accepted() >= dialsUntilThePass
	})

	dialed := first.Accepted() + second.Accepted()
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "dials, none after the signal", dialed, first.Accepted()+second.Accepted())
	difftest.Assert(t, "canceled stage", connectingStage, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	difftest.Assert(
		t,
		"warned before the pass",
		[]any{"no_nats_greeting"},
		logtest.Values(logs.All(t, eventUnreachable), "reason"),
	)
}

func connectionClosedAfterServingIsCodeOne(t *testing.T, port int) {
	onPort := func(options *server.Options) {
		options.Port = port
	}
	cluster := rightstest.StartNATS(t, singleNode, onPort)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	address := "nats://" + net.JoinHostPort(porttest.LoopbackHost, strconv.Itoa(port))
	options := rightstest.ConnOptions(t, rights.IngesterName, address)
	stack := rolestacktest.With(conntest.ConnOnly(t, options, life, logtest.Logger(logs)), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	waittest.Eventually(t, "serving", life.Served)

	cluster.Stop(0)
	natsjstest.Start(t, singleNode, onPort, natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: revokedRights,
	}))

	rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
	exit := logs.Event(t, rolestack.EventComponentExit)
	difftest.Assert(t, "component", componentConn, exit["component"])
	difftest.Assert(t, "level", logtest.LevelError, exit["level"])
	logtest.AssertErrors(t, logs, rolestack.EventComponentExit)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
	logtest.AssertNoLine(t, logs, rolestack.EventStopFailed)
	if message, _ := exit["error"].(string); !strings.Contains(message, connectionClosed) ||
		!strings.Contains(strings.ToLower(message), "authorization violation") {
		t.Errorf("component_exit error = %q, want the closed connection and its cause", message)
	}
	if logtest.LineWith(t, logs, "nats.error", "connection", "publish")() == false {
		t.Errorf("no nats.error names the cause:\n%s", logs.String())
	}
}

func revokedRights(string) (natsjstest.Rights, bool) {
	return natsjstest.Rights{}, false
}

func passwordAuth(options *server.Options) {
	options.Username = natsUser
	options.Password = natsPassword
}

func authCluster(t *testing.T, nodes int, advertise string) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, nodes, passwordAuth, func(options *server.Options) {
		options.ClientAdvertise = advertise
	})
}

func TestBadCredentialsBehindAnotherFailingServerExitOne(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T) []string
		runs int
	}{
		{
			name: "a refused second url",
			args: func(t *testing.T) []string {
				return []string{natsjstest.RefusedURL}
			},
			runs: badCredentialRuns,
		},
		{
			name: "a second url that closes at once",
			args: func(t *testing.T) []string {
				return []string{natsjstest.ClosingEndpoint(t).URL}
			},
			runs: badCredentialRuns,
		},
		{
			name: "a silent second url",
			args: func(t *testing.T) []string {
				return []string{natsjstest.SilentEndpoint(t).URL}
			},
			runs: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			urls := append([]string{authCluster(t, singleNode, "").URLs()[0]}, tt.args(t)...)
			for range tt.runs {
				assertBadCredentialsExitOne(t, rightstest.ConnOptions(t, rights.IngesterName, urls...))
			}
		})
	}
	t.Run("a second url that does not resolve", func(t *testing.T) {
		mapped := natsjstest.NewMapped(t)
		serveTLS := natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, clientUnverified)
		cluster := natsjstest.Start(t, singleNode, serveTLS, passwordAuth)
		unresolved := natsjstest.UnresolvedName()
		options := rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()[0], unresolved.URL)
		options.TLSCAFile = mapped.Authority.CAFile
		options.Network = unresolved
		for range badCredentialRuns {
			assertBadCredentialsExitOne(t, options)
		}
	})
	t.Run("one url whose neighbour advertises an unreachable address", func(t *testing.T) {
		cluster := authCluster(t, threeNodes, porttest.Refused)
		assertBadCredentialsExitOne(t, rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()[0]))
	})
}

func assertBadCredentialsExitOne(t *testing.T, options *natsjs.ConnOptions) {
	t.Helper()
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	stack := rolestacktest.With(conntest.ConnOnly(t, options, life, logtest.Logger(logs)), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", connectingStage, failed["stage"])
	if message, _ := failed["error"].(string); !strings.Contains(strings.ToLower(message), "authorization violation") {
		t.Errorf("start_failed error = %q, want the authorization violation", message)
	}
	logtest.AssertErrors(t, logs, rolestack.EventStartFailed)
}

func TestTheConnLayerKeepsASignalDuringItsWait(t *testing.T) {
	refused := natsjstest.RefusedURL
	synctest.Test(t, func(t *testing.T) {
		logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
		life := rolestack.NewLifecycle(logtest.Logger(logs))
		options := rightstest.ConnOptions(t, rights.IngesterName, refused)
		stack := rolestacktest.With(conntest.ConnOnly(t, options, life, logtest.Logger(logs)), life, logtest.Logger(logs))
		done := rolestacktest.Start(t, stack, notify.Context)
		time.Sleep(waitedFakeTime)
		synctest.Wait()

		notify.Send()

		rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
		difftest.Assert(t, "canceled stage", connectingStage, logs.Event(t, rolestack.EventStartCanceled)["stage"])
		logtest.AssertNoLine(t, logs, rolestack.EventStartFailed)
	})
}

type portSource func(t *testing.T) int

func TestNATSOnAPortPickedAndReleasedBeforeItsBind(t *testing.T) {
	bandPort := func(t *testing.T) int {
		t.Helper()
		offset, err := rand.Int(rand.Reader, big.NewInt(releasedPorts))
		if err != nil {
			t.Fatalf("pick a port: %v", err)
		}
		return firstReleasedPort + int(offset.Int64())
	}
	pick := func(t *testing.T, next portSource) int {
		t.Helper()
		for range releasedPickAttempts {
			port := next(t)
			address := net.JoinHostPort(porttest.LoopbackHost, strconv.Itoa(port))
			listener, err := new(net.ListenConfig).Listen(t.Context(), porttest.Network, address)
			if errors.Is(err, syscall.EADDRINUSE) {
				continue
			}
			if err != nil {
				t.Fatalf("pick port %d: %v", port, err)
			}
			if err := listener.Close(); err != nil {
				t.Fatalf("release the picked port %d: %v", port, err)
			}
			return port
		}
		t.Fatalf("no free port among %d picks from %d on", releasedPickAttempts, firstReleasedPort)
		return 0
	}
	t.Run("NATS coming up late is joined without restart", func(t *testing.T) {
		natsComingUpLateIsJoinedWithoutRestart(t, pick(t, bandPort))
	})
	t.Run("a connection closed after serving is code one", func(t *testing.T) {
		connectionClosedAfterServingIsCodeOne(t, pick(t, bandPort))
	})
	t.Run("a held port is skipped", func(t *testing.T) {
		held, free := heldPort(t), pick(t, bandPort)
		if !inBand(free) {
			t.Fatalf("band pick returned port %d, want %d-%d", free, firstReleasedPort, firstReleasedPort+releasedPorts-1)
		}
		if port := pick(t, sequence(held, free)); port != free {
			t.Fatalf("pick returned port %d, want the free band port %d after the held %d", port, free, held)
		}
	})
}

func inBand(port int) bool {
	return port >= firstReleasedPort && port < firstReleasedPort+releasedPorts
}

func heldPort(t *testing.T) int {
	t.Helper()
	address, ok := porttest.Listen(t).Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("held listener address is not TCP")
	}
	return address.Port
}

func sequence(ports ...int) portSource {
	next := 0
	return func(t *testing.T) int {
		t.Helper()
		if next == len(ports) {
			t.Fatalf("pick asked for port %d of %d", next+1, len(ports))
		}
		port := ports[next]
		next++
		return port
	}
}
