package main

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"
	"google.golang.org/grpc/codes"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	quickStatsInterval  = 100 * time.Millisecond
	layerStats          = "stats"
	layerHTTP           = "http"
	quickReload         = time.Second
	quickRetry          = 200 * time.Millisecond
	quickCheck          = 200 * time.Millisecond
	quickReread         = 500 * time.Millisecond
	pastMaxStaleness    = 46 * time.Second
	alertRaised         = "raised"
	alertCleared        = "cleared"
	authAlertPrefix     = "auth."
	staleAlertEvent     = "auth.token_directory_stale"
	regressedAlertEvent = "auth.token_sequence_regressed"
	blockedAlertEvent   = "auth.token_revoke_blocked"
	driftAlertEvent     = "auth.token_bucket_drift"
	epochAlertEvent     = "auth.token_epoch_changed"
	massAlertEvent      = "auth.token_mass_revoke"
	writeStaleAlert     = "nats.write_probe_stale"
)

func layerNamed(t *testing.T, role *rolestack.Stack, name string) *rolestack.Layer {
	t.Helper()
	for index := range role.Layers {
		if role.Layers[index].Name == name {
			return &role.Layers[index]
		}
	}
	t.Fatalf("no layer %s", name)
	return nil
}

func tunedIngester(
	t *testing.T,
	setup *ingesterSetup,
	logs *logtest.Buffer,
	tune func(directory *tokensunit.Guard),
) (*signaltest.Notify, <-chan rolestack.ExitCode, *rolestack.Lifecycle) {
	t.Helper()
	notify := signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := stackOf(t)(ingesterStack(setup, life, logtest.Logger(logs)))
	role.StatsInterval = quickStatsInterval
	*layerNamed(t, role, layerStats) = role.StatsLayer()
	tune(layerNamed(t, role, tokensunit.LayerDirectory).Unit.(*tokensunit.Guard))
	return notify, rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context), life
}

func quickDirectory(directory *tokensunit.Guard) {
	directory.Options.ReloadInterval = quickReload
	directory.Options.RetryEvery = quickRetry
	directory.Options.CheckTime = quickCheck
	directory.Options.RereadTime = quickReread
}

func TestAStaleDirectoryNeverAffectsLivenessOrReadiness(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	var checksLost atomic.Bool
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if checksLost.Load() && strings.HasPrefix(f.Subject, tokenStreamInfo) {
			return natsjstest.LoseReply()
		}
		return natsjstest.Forward()
	})
	logs := &logtest.Buffer{}
	setup := ingesterOn(t, []string{proxy.URL()})
	clock := &clocktest.Shifted{}
	setup.Clock = clock
	notify, done, life := tunedIngester(t, setup, logs, quickDirectory)
	waittest.Eventually(t, "serving", life.Served)
	api := apiAddressOf(t, logs)
	otlpAddress := otlpAddressOf(t, logs)

	checksLost.Store(true)
	clock.Shift(pastMaxStaleness)
	stale := []any{
		exportOnce(t, otlpAddress, otlptest.WithTestToken()),
		statusOf(t, api, connectapi.HealthPath),
		statusOf(t, api, connectapi.ReadyPath),
	}
	waittest.Eventually(t, "the stale alert", logtest.LineWith(t, logs, staleAlertEvent, "state", alertRaised))
	checksLost.Store(false)
	waittest.Eventually(t, "the stale alert cleared", logtest.LineWith(t, logs, staleAlertEvent, "state", alertCleared))
	fresh := exportOnce(t, otlpAddress, otlptest.WithTestToken())

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "export, health and readiness while stale", []any{
		codes.Unavailable,
		http.StatusOK,
		http.StatusOK,
	}, stale)
	difftest.Assert(t, "export once fresh again on the shifted clock", codes.OK, fresh)
}

func TestIngesterRaisesAuthAlerts(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	grantToken(t, otlptest.TokenOf(secondTokenID), defaultTenant, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup := ingesterOn(t, cluster.URLs())
	notify, done, life := tunedIngester(t, setup, logs, quickDirectory)
	waittest.Eventually(t, "serving", life.Served)
	js := natsjstest.JetStream(t, cluster.URLs()[0])

	purgeTokenBucket(t, js)
	waittest.Eventually(t, "the mass revoke alert", logtest.LineWith(t, logs, massAlertEvent, "state", alertRaised))
	natsjstest.EditStream(t, cluster.URLs()[0], tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.AllowRollup = true
	})
	waittest.Eventually(t, "the drift alert", logtest.LineWith(t, logs, driftAlertEvent, "state", alertRaised))

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "alerts of the final report", map[string]any{
		staleAlertEvent:     false,
		regressedAlertEvent: false,
		blockedAlertEvent:   false,
		driftAlertEvent:     true,
		epochAlertEvent:     false,
		massAlertEvent:      true,
	}, authAlerts(t, logs))
}

func TestIngesterStartsOnAnIrreversibleBucketAndAlerts(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	natsjstest.EditStream(t, cluster.URLs()[0], tokens.StreamName, func(config *jetstream.StreamConfig) {
		config.DenyPurge = true
	})
	logs := &logtest.Buffer{}
	setup := ingesterOn(t, cluster.URLs())
	notify, done, life := tunedIngester(t, setup, logs, quickDirectory)
	waittest.Eventually(t, "serving", life.Served)
	otlpAddress := otlpAddressOf(t, logs)
	waittest.Eventually(t, "the revoke blocked alert", logtest.LineWith(t, logs, blockedAlertEvent, "state", alertRaised))
	exported := exportOnce(t, otlpAddress, otlptest.WithTestToken())

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "an export on an irreversible bucket", codes.OK, exported)
	difftest.Assert(t, "alerts of the final report", map[string]any{
		staleAlertEvent:     false,
		regressedAlertEvent: false,
		blockedAlertEvent:   true,
		driftAlertEvent:     false,
		epochAlertEvent:     false,
		massAlertEvent:      false,
	}, authAlerts(t, logs))
}

func authAlerts(t *testing.T, logs *logtest.Buffer) map[string]any {
	t.Helper()
	final := logs.All(t, rolestack.EventPipelineStats)
	alerts, _ := final[len(final)-1]["alerts"].(map[string]any)
	return lo.PickBy(alerts, func(event string, _ any) bool {
		return strings.HasPrefix(event, authAlertPrefix)
	})
}

func purgeTokenBucket(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	stream, err := js.Stream(t.Context(), tokens.StreamName)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if err := stream.Purge(t.Context()); err != nil {
		t.Fatalf("Purge: %v", err)
	}
}

func startOpenedLater(t *testing.T, open rightstest.OpenByClient) (*natsjstest.Cluster, *atomic.Bool) {
	t.Helper()
	var opened atomic.Bool
	cluster := natsjstest.Start(t, singleNATSNode, natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: func(clientName string) (natsjstest.Rights, bool) {
			if opened.Load() {
				return rightstest.OpenedRights(open)(clientName)
			}
			return rightstest.OpenedRights(nil)(clientName)
		},
	}))
	return cluster, &opened
}

func TestAnOpenWriteRaisesTheWriteAlert(t *testing.T) {
	cluster, opened := startOpenedLater(t, rightstest.EveryLinkOpens(rights.IngesterName, purgeTokenStream))
	ensureStreams(t, cluster.URLs()...)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup := ingesterOn(t, cluster.URLs())
	notify, done, life := tunedIngester(t, setup, logs, quickDirectory)
	waittest.Eventually(t, "serving", life.Served)
	opened.Store(true)
	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "the write alert raised after the reconnect",
		logtest.LineWith(t, logs, rolestacktest.EventWriteNotDenied, "state", alertRaised))

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	final := logs.All(t, rolestack.EventPipelineStats)
	alerts, _ := final[len(final)-1]["alerts"].(map[string]any)
	difftest.Assert(t, "write alerts of the final report", map[string]any{
		rolestacktest.EventWriteNotDenied: true,
		writeStaleAlert:                   false,
	}, lo.PickByKeys(alerts, []string{rolestacktest.EventWriteNotDenied, writeStaleAlert}))
}
