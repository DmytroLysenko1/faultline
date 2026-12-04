package natsunit_test

import (
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/conntest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	singleNode       = 1
	eventUnreachable = "nats.unreachable"
	connectingStage  = "conn/dial"
	componentConn    = "conn"
	connectionClosed = "nats connection closed outside its stop"
)

func TestNATSComingUpLateIsJoinedWithoutRestart(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	port := porttest.FreePort(t)
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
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
	role := conntest.ConnOnly(t, setup, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "the url pass begins", func() bool {
		return first.Accepted()+second.Accepted() > 2
	})

	signalled := time.Now()
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	if took := time.Since(signalled); took > 2*rightstest.ConnectTimeout {
		t.Errorf("the pass ended %s after the signal, want at once (at most %s)", took, 2*rightstest.ConnectTimeout)
	}
	difftest.Assert(t, "canceled stage", connectingStage, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	difftest.Assert(
		t,
		"warned before the pass",
		[]any{"no_nats_greeting"},
		logtest.Values(logs.All(t, eventUnreachable), "reason"),
	)
}

func TestAConnectionClosedAfterServingIsCodeOne(t *testing.T) {
	port := porttest.FreePort(t)
	onPort := func(options *server.Options) {
		options.Port = port
	}
	cluster := rightstest.StartNATS(t, singleNode, onPort)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	address := "nats://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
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
