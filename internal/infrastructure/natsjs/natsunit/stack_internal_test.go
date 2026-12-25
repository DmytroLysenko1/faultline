package natsunit

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	singleNode        = 1
	unknownRoleName   = "admin"
	waitedFakeTime    = 61 * time.Second
	connectingStage   = "conn/dial"
	streamSubject     = "spans.p0"
	repeatedAsks      = 12
	foreignSubject    = "other.p0"
	exitedWithin      = 100 * time.Millisecond
	topologyDrift     = "nats.topology_drift"
	streamsNotReady   = "nats.streams_not_ready"
	testPublishBudget = 2 * time.Second
	testRequestSlots  = 10
)

func connLayerOf(
	tb testing.TB,
	options *natsjs.ConnOptions,
	role string,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) (rolestack.Layer, *Conns) {
	tb.Helper()
	layer, conns, err := ConnLayer(&ConnConfig{
		NATS:           natsunittest.Settings(tb, options),
		InboxPrefixEnv: inboxPrefixEnv,
		Clock:          options.Clock,
		Role:           role,
		Writes:         JournalWrites(),
		Logger:         logger,
	}, phases)
	if err != nil {
		tb.Fatalf("ConnLayer: %v", err)
	}
	return layer, conns
}

func journalOptions() *journal.Options {
	return &journal.Options{
		Tenant:         tenanttest.Tenant,
		Topology:       rightstest.Topology(),
		PublishTimeout: testPublishBudget,
		Clock:          clock.System{},
	}
}

func journalLayerOf(
	tb testing.TB,
	conns *Conns,
	options *journal.Options,
	phases rolestack.PhaseLog,
	logger *slog.Logger,
) (rolestack.Layer, *Journals) {
	tb.Helper()
	layer, journals, err := JournalLayer(conns, journalConfig(options, logger), phases)
	if err != nil {
		tb.Fatalf("JournalLayer: %v", err)
	}
	return layer, journals
}

func journalConfig(options *journal.Options, logger *slog.Logger) *JournalConfig {
	return &JournalConfig{
		Options:      *options,
		RequestSlots: testRequestSlots,
		Logger:       logger,
	}
}

func publishingLayers(
	tb testing.TB,
	options *natsjs.ConnOptions,
	life *rolestack.Lifecycle,
	logs *logtest.Buffer,
) []rolestack.Layer {
	tb.Helper()
	return publishingLayersWith(tb, options, journalOptions(), life, logs)
}

func publishingLayersWith(
	tb testing.TB,
	options *natsjs.ConnOptions,
	journalSettings *journal.Options,
	life *rolestack.Lifecycle,
	logs *logtest.Buffer,
) []rolestack.Layer {
	tb.Helper()
	conn, conns := connLayerOf(tb, options, rights.ProcessorName, life, logtest.Logger(logs))
	published, _ := journalLayerOf(tb, conns, journalSettings, life, logtest.Logger(logs))
	return []rolestack.Layer{conn, published}
}

func TestAlternatingDialClassesWarnOncePerClass(t *testing.T) {
	flapping := natsjstest.FlappingEndpoint(t)
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		life := rolestack.NewLifecycle(logtest.Logger(logs))
		current, _ := connLayerOf(
			t,
			rightstest.ConnOptions(t, rights.IngesterName, flapping.URL),
			rights.IngesterName,
			life,
			logtest.Logger(logs),
		)
		view := rolestacktest.Idle()
		ctx, cancel := context.WithCancelCause(t.Context())
		started := make(chan error, 1)
		go func() {
			started <- current.Unit.Start(ctx, view)
		}()

		time.Sleep(waitedFakeTime)
		cancel(signaltest.ErrSignal)

		if err := <-started; !errors.Is(err, context.Canceled) {
			t.Fatalf("start = %v, want the cancel", err)
		}
		reasons := logtest.Values(logs.All(t, EventUnreachable), "reason")
		difftest.Assert(t, "warned classes", []any{"no_nats_greeting", "network"}, reasons)
		reminders := logs.All(t, rolestack.EventStillWaiting)
		difftest.Assert(t, "reminders", []any{30.0, 60.0}, logtest.Values(reminders, "elapsed_seconds"))
		difftest.Assert(t, "seen classes", []any{"network", "no_nats_greeting"}, reminders[1]["seen_reasons"])
		difftest.Assert(t, "state", "connecting", reminders[0]["state"])
		perURL, _ := reminders[1]["per_url"].([]any)
		difftest.Assert(t, "hosts of the last pass", []any{natsjstest.HostPort(t, flapping.URL)}, valuesOfAny(perURL, "host"))
		if reminders[1]["reason"] == nil || reminders[1]["last_error"] == nil {
			t.Errorf("still_waiting = %v, want the current class and its error", reminders[1])
		}
	})
}

func valuesOfAny(entries []any, key string) []any {
	values := make([]any, 0, len(entries))
	for _, entry := range entries {
		record, _ := entry.(map[string]any)
		values = append(values, record[key])
	}
	return values
}

func TestAConnUnitOfAnUnknownRoleFailsBeforeItDials(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	silent := natsjstest.SilentEndpoint(t)
	options := rightstest.ConnOptions(t, rights.IngesterName, silent.URL)
	conn, _ := connLayerOf(t, options, unknownRoleName, life, logtest.Logger(logs))

	done := rolestacktest.Start(t, rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn},
	}, life, logtest.Logger(logs)), notify.Context)

	rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
	difftest.Assert(t, "error", `unknown role "admin"`, logs.Event(t, rolestack.EventStartFailed)["error"])
	logtest.AssertNoLine(t, logs, EventUnreachable)
}

func TestTheIngesterWaitsForTheProcessorToCreateTheStreams(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := &rolestack.Stack{
		Layers: publishingLayers(t, rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()...), life, logs),
	}
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(
		t,
		"waiting for the streams",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingStreams)),
	)

	rightstest.EnsureStreams(t, cluster.URLs()...)

	waittest.Eventually(t, "serving once the streams exist", life.Served)
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	want := []string{"starting", "connecting", "waiting_streams", "serving", "draining", "stopped"}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, logs))
	diff, _ := logs.Event(t, streamsNotReady)["error"].(string)
	if !strings.Contains(diff, "SPANS_P0 stream: want present, nats has missing") {
		t.Errorf("streams_not_ready diff = %q, want the missing stream named", diff)
	}
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}

func TestABadTopologyConfigExitsTwoNotWaits(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	js := natsjstest.JetStream(t, cluster.URLs()[0])
	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     rightstest.Topology().Stream(0),
		Subjects: []string{foreignSubject},
	})
	if err != nil {
		t.Fatalf("create a foreign stream: %v", err)
	}
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := &rolestack.Stack{
		Layers: publishingLayers(t, rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()...), life, logs),
	}

	code := <-rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	rolestacktest.AssertCode(t, code, rolestack.ExitConfig, logs)

	drift := logs.Event(t, topologyDrift)
	difftest.Assert(t, "stage", StageAwaitStreams, drift["stage"])
	if diff, _ := drift["diff"].(string); !strings.Contains(diff, "SPANS_P0 subjects: want spans.p0, nats has other.p0") {
		t.Errorf("topology_drift diff = %q, want the foreign subjects named", diff)
	}
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "aborting", "stopped"}, rolestacktest.Timeline(t, logs))
	logtest.AssertErrors(t, logs, topologyDrift)
}

func TestAStreamNoteIsAWarningNotAWait(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	rightstest.EnsureStreams(t, cluster.URLs()...)
	logs := &logtest.Buffer{}
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	options := journalOptions()
	options.Topology.MaxBytesPerPartition = 2 * rightstest.StreamBytes
	conn, conns := connLayerOf(
		t,
		rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()...),
		rights.IngesterName,
		life,
		logtest.Logger(logs),
	)
	published, _ := journalLayerOf(t, conns, options, life, logtest.Logger(logs))
	notify := signaltest.NewNotify()
	done := rolestacktest.Start(t, rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn, published},
	}, life, logtest.Logger(logs)), notify.Context)

	waittest.Eventually(t, "serving", life.Served)
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	note := logs.Event(t, streamwait.EventStreamNotes)
	diff, _ := note["diff"].(string)
	if !strings.Contains(diff, "max_bytes") {
		t.Errorf("stream_notes diff = %q, want the max_bytes note", diff)
	}
	_, hasRatio := note["ratio"]
	difftest.Assert(t, "the note's found value under its field, no ratio for a stream note", []bool{true, false},
		[]bool{note["max_bytes"] != nil, hasRatio})
	logtest.AssertNoLine(t, logs, streamsNotReady)
}

func TestTheJournalLayerKeepsASignalDuringItsWait(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := &rolestack.Stack{
		Layers: publishingLayers(t, rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()...), life, logs),
	}
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(
		t,
		"waiting for the streams",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingStreams)),
	)

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", StageAwaitStreams, logs.Event(t, rolestack.EventStartCanceled)["stage"])
}

func holdFirstPublish(proxy *natsjstest.Proxy) (*natsjstest.HeldFrame, <-chan struct{}) {
	verdict, held := natsjstest.Hold()
	fired := make(chan struct{})
	var once atomic.Bool
	proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
		if frame.Subject == streamSubject && once.CompareAndSwap(false, true) {
			close(fired)
			return verdict
		}
		return natsjstest.Forward()
	})
	return held, fired
}

func TestAJournalStopOnAClosedConnectionFailsFast(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	rightstest.EnsureStreams(t, cluster.URLs()...)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	logs := &logtest.Buffer{}
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	options := journalOptions()
	options.PublishTimeout = journal.MaxPublishTimeout
	layers := publishingLayersWith(t, rightstest.ConnOptions(t, rights.IngesterName, proxy.URL()), options, life, logs)
	views := []rolestack.Supervisor{rolestacktest.Idle(), rolestacktest.Idle()}
	for index := range layers {
		if err := layers[index].Unit.Start(t.Context(), views[index]); err != nil {
			t.Fatalf("start %s: %v", layers[index].Name, err)
		}
	}
	held, fired := holdFirstPublish(proxy)
	t.Cleanup(held.Release)
	appended := make(chan error, 1)
	journals := layers[1].Unit.(*Journals)
	go func() {
		appended <- journals.Opened().Append(t.Context(), []span.Span{telemetrytest.Client(t, 1, 1, "GET /", nil)})
	}()
	<-fired
	probing := exitOf(t, views[0], componentWriteProbe)

	stopConnection(t, &layers[0])
	difftest.Assert(t, "conn components before and after the stop", []componentExit{
		{},
		{
			Exited: true,
		},
		{
			Exited: true,
		},
	}, []componentExit{
		probing,
		exitOf(t, views[0], componentConn),
		exitOf(t, views[0], componentWriteProbe),
	})
	stopping, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
	defer cancel()
	if err := layers[1].Unit.Stop(stopping); err != nil || stopping.Err() != nil {
		t.Errorf("journal stop on a closed connection = %v with its budget %v, want nil before the budget ends", err,
			stopping.Err())
	}
	if appendErr := <-appended; appendErr == nil {
		t.Error("the in-flight append succeeded on a closed connection, want it refused")
	}
	failed := journals.Opened().Stats().Failed
	difftest.Assert(t, "appends ended by the closed connection and by the publish timeout", []uint64{1, 0},
		[]uint64{failed[natsjs.ReasonClosed], failed[natsjs.ReasonTimeout]})
	if layers[1].Ready() {
		t.Error("the journal reports ready on a closed connection")
	}
}

func TestTheJournalStopWaitsForAnInFlightAppendAndRefusesNewOnes(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	rightstest.EnsureStreams(t, cluster.URLs()...)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	logs := &logtest.Buffer{}
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	options := journalOptions()
	options.PublishTimeout = journal.MaxPublishTimeout
	layers := publishingLayersWith(t, rightstest.ConnOptions(t, rights.IngesterName, proxy.URL()), options, life, logs)
	views := []rolestack.Supervisor{rolestacktest.Idle(), rolestacktest.Idle()}
	for index := range layers {
		if err := layers[index].Unit.Start(t.Context(), views[index]); err != nil {
			t.Fatalf("start %s: %v", layers[index].Name, err)
		}
	}
	held, fired := holdFirstPublish(proxy)
	t.Cleanup(held.Release)
	journals := layers[1].Unit.(*Journals)
	appended := make(chan error, 1)
	go func() {
		appended <- journals.Opened().Append(t.Context(), []span.Span{telemetrytest.Client(t, 1, 1, "GET /", nil)})
	}()
	<-fired
	stopped := make(chan error, 1)
	go func() {
		stopping, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
		defer cancel()
		stopped <- layers[1].Unit.Stop(stopping)
	}()

	waittest.Eventually(t, "the stopping journal refuses a new append", func() bool {
		late := journals.Opened().Append(t.Context(), []span.Span{telemetrytest.Client(t, 2, 1, "GET /", nil)})
		return errors.Is(late, ingest.ErrNotAttempted)
	})
	select {
	case err := <-stopped:
		t.Fatalf("journal stop = %v before the held append ended, want it to wait", err)
	default:
	}
	held.Release()

	if err := <-stopped; err != nil {
		t.Errorf("journal stop once the held append ended = %v, want nil", err)
	}
	if appendErr := <-appended; appendErr != nil {
		t.Errorf("the held append = %v, want its PubAck", appendErr)
	}
	difftest.Assert(t, "appends refused by the stop", uint64(1), journals.Opened().Stats().Closing)
	stopConnection(t, &layers[0])
}

func TestAServerWithoutJetStreamIsAVisibleWait(t *testing.T) {
	proxy := natsjstest.StartProxy(t, natsjstest.StartWithoutJetStream(t, rightstest.NamedAuth()))
	var asked atomic.Int32
	proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(frame.Subject, natsjstest.StreamInfoAPIPrefix) {
			asked.Add(1)
		}
		return natsjstest.Forward()
	})
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := &rolestack.Stack{
		Layers: publishingLayers(t, rightstest.ConnOptions(t, rights.IngesterName, proxy.URL()), life, logs),
	}
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(
		t,
		"waiting for JetStream",
		logtest.LineWith(t, logs, rolestack.EventState, "reason", streamwait.ReasonJetStreamUnavailable),
	)
	waittest.Eventually(t, "several verification rounds", func() bool {
		return asked.Load() > repeatedAsks
	})

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	warned := logs.All(t, "nats."+streamwait.ReasonJetStreamUnavailable)
	difftest.Assert(t, "one warning for the class", 1, len(warned))
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "waiting_streams", "draining", "stopped"},
		rolestacktest.Timeline(t, logs))
	difftest.Assert(t, "canceled stage", StageAwaitStreams, logs.Event(t, rolestack.EventStartCanceled)["stage"])
}

func TestTheJournalBudgetFollowsThePublishTimeout(t *testing.T) {
	options := journalOptions()
	options.PublishTimeout = journal.MaxPublishTimeout

	logger := logtest.Logger(&logtest.Buffer{})
	_, conns := connLayerOf(t, rightstest.ConnOptions(t, rights.IngesterName, loopbackURL), rights.IngesterName, nil, logger)
	current, _ := journalLayerOf(t, conns, options, rolestack.NewLifecycle(logger), logger)

	difftest.Assert(t, "stop budget", journal.MaxPublishTimeout, current.StopBudget)
}

func TestTheJournalLayerRefusesAPublishTimeoutOutsideItsRangeBeforeItStarts(t *testing.T) {
	options := journalOptions()
	options.PublishTimeout = journal.MaxPublishTimeout + time.Nanosecond

	_, _, err := JournalLayer(nil, journalConfig(options, logtest.Logger(&logtest.Buffer{})), nil)

	refused, ok := errors.AsType[*fielderr.Error](err)
	if !ok {
		t.Fatalf("JournalLayer = %v, want a field error", err)
	}
	difftest.Assert(t, "refused field", journal.FieldPublishTimeout, refused.Field)
}

func stopConnection(t *testing.T, current *rolestack.Layer) {
	t.Helper()
	stopping, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
	defer cancel()
	if err := current.Unit.Stop(stopping); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("conn stop = %v, want the connection closed", err)
	}
	for _, link := range current.Unit.(*Conns).Conn().Links() {
		if !link.NATS.IsClosed() {
			t.Errorf("the %s link is open after the conn stop", link.Role)
		}
	}
}

func TestTheConnLayerHandsItsLiveConnectionToTheLayersAbove(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	conn, source := connLayerOf(
		t,
		rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()...),
		rights.IngesterName,
		life,
		logtest.Logger(logs),
	)
	stack := rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn},
	}, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)

	waittest.Eventually(t, "serving", life.Served)
	handed := source.Conn()
	if handed == nil || !handed.Connected() {
		t.Fatalf("conns() while serving = %v, want a connected connection", handed)
	}
	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	if source.Conn() != handed {
		t.Errorf("conns() after stop is another connection than the one handed while serving")
	}
	if handed.Connected() {
		t.Errorf("the handed connection is still connected after the layer stopped")
	}
}

type componentExit struct {
	Exited bool
	Err    error
}

func exitOf(t *testing.T, view rolestack.Supervisor, component string) componentExit {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), exitedWithin)
	defer cancel()
	exited, err := view.Wait(ctx, component)
	return componentExit{
		Exited: exited,
		Err:    err,
	}
}

func TestTheReadinessFollowsThePublishConnection(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	rightstest.EnsureStreams(t, cluster.URLs()...)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	release := make(chan struct{})
	held := &rolestacktest.Layer{
		Name:     "held",
		StopHold: release,
	}
	role := &rolestack.Stack{}
	role.Layers = append(
		publishingLayers(t, rightstest.ConnOptions(t, rights.IngesterName, cluster.URLs()...), life, logs),
		held.Build(&logtest.EventLog{}),
	)
	ready := role.Readiness()
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "ready", ready)

	cluster.Stop(0)
	waittest.Eventually(t, "not ready without NATS", func() bool {
		return !ready()
	})
	cluster.Restart(0)
	waittest.Eventually(t, "ready again after the reconnect", ready)
	notify.Send()
	waittest.Eventually(
		t,
		"draining",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateDraining)),
	)

	draining := ready()
	close(release)

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "ready while draining", false, draining)
}
