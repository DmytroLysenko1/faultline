package natsunit

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/samber/lo"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	testInstance   = "natsunit-test"
	linksPerConn   = 3
	stopRaceRounds = 200
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func dialTest(t *testing.T, url string) *natsjs.Conn {
	t.Helper()
	return natsunittest.DialAs(t, url, natsjstest.WriteCreds(t), testInstance)
}

func refusedConns(t *testing.T) *Conns {
	t.Helper()
	logger := logtest.Logger(&logtest.Buffer{})
	options := natsunittest.OptionsOf(natsjstest.RefusedURL, natsjstest.WriteCreds(t), testInstance)
	_, conns := connLayerOf(t, options, rights.IngesterName, rolestack.NewLifecycle(logger), logger)
	return conns
}

func TestARetryAfterACancelledURLPassEndsWithoutAWait(t *testing.T) {
	retrying := refusedConns(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		started := time.Now()

		err := retrying.awaitRetry(ctx, newDialWait(started), nats.ErrNoServers)

		took := time.Since(started)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("awaitRetry = %v, want the cancel", err)
		}
		difftest.Assert(t, "time spent after the cancel", time.Duration(0), took)
	})
}

func TestAStartCancelledBetweenTwoDialsEndsAtOnce(t *testing.T) {
	starting := refusedConns(t)
	synctest.Test(t, func(t *testing.T) {
		const cancelAfter = dialPause / 2
		ctx, cancel := context.WithCancel(t.Context())
		stopTimer := time.AfterFunc(cancelAfter, cancel)
		defer stopTimer.Stop()
		started := time.Now()

		err := starting.Start(ctx, nil)

		took := time.Since(started)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Start = %v, want the cancel", err)
		}
		difftest.Assert(t, "time from the start to its end", cancelAfter, took)
	})
}

func closedLinks(closedRole int) *natsjs.Conn {
	channels := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	links := make([]*natsjs.Link, len(channels))
	for index := range channels {
		links[index] = &natsjs.Link{
			NATS:   &nats.Conn{},
			Closed: channels[index],
		}
	}
	if closedRole >= 0 {
		close(channels[closedRole])
	}
	return &natsjs.Conn{
		Publish: links[0],
		Feed:    links[1],
		Control: links[2],
	}
}

func TestAnyLinkClosedOutsideItsStopIsAnExit(t *testing.T) {
	for role := range linksPerConn {
		conn := closedLinks(role)
		watched := &Conns{
			conn:     conn,
			stopping: make(chan struct{}),
		}

		err := watched.watch()

		if !errors.Is(err, errConnectionClosed) {
			t.Errorf("link %d closed: watch = %v, want errConnectionClosed", role, err)
		}
	}
}

func TestALinkClosedByItsStopIsNoExit(t *testing.T) {
	for range stopRaceRounds {
		conn := closedLinks(0)
		watched := &Conns{
			conn:     conn,
			stopping: make(chan struct{}),
		}
		close(watched.stopping)

		if err := watched.watch(); err != nil {
			t.Fatalf("watch with stopping and a closed link both ready = %v, want nil", err)
		}
	}
}

func TestTheStopSeesALinkThatClosedBeforeIt(t *testing.T) {
	url := natsjstest.StartWithoutJetStream(t)
	conn := dialTest(t, url)
	stopped := &Conns{
		conn: conn,
	}
	before := stopped.closedBefore()

	conn.Feed.NATS.Close()

	after := stopped.closedBefore()
	difftest.Assert(t, "no link closed, then the feed", []bool{true, true}, []bool{before == nil, after == conn.Feed})
}

func TestOnlyOneSideReportsAClosedConnection(t *testing.T) {
	tests := []struct {
		name string
		args bool
	}{
		{
			name: "the watcher sees it first, the stop stays clean",
		},
		{
			name: "the stop sees it first, the watcher stays quiet",
			args: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := natsjstest.StartWithoutJetStream(t)
			watched := &Conns{
				conn:     dialTest(t, url),
				stopping: make(chan struct{}),
			}
			watched.conn.Feed.NATS.Close()
			stopFirst := []error{}
			if tt.args {
				stopFirst = append(stopFirst, closedOrNil(watched.claimClosedBefore()))
				close(watched.stopping)
			}

			watchErr := watched.watch()
			claimed := closedOrNil(watched.claimClosedBefore())

			reported := lo.Filter(append(stopFirst, watchErr, claimed), func(err error, _ int) bool {
				return err != nil
			})
			difftest.Assert(t, "reports of one close", 1, len(reported))
		})
	}
}

func closedOrNil(link *natsjs.Link) error {
	if link == nil {
		return nil
	}
	return closedCause(link)
}

func TestTheStopReportsTheCauseOfALinkClosedBeforeIt(t *testing.T) {
	url := natsjstest.StartWithoutJetStream(t)
	stopped := &Conns{
		conn:        dialTest(t, url),
		stopping:    make(chan struct{}),
		cancelProbe: func() {},
		sup:         rolestacktest.Idle(),
	}
	stopped.conn.Feed.NATS.Close()

	err := stopped.Stop(t.Context())

	if !errors.Is(err, errConnectionClosed) || !strings.Contains(err.Error(), testInstance+"-feed") {
		t.Errorf("stop = %v, want the closed feed link named", err)
	}
}

func unansweredConns(t *testing.T, logs *logtest.Buffer) *Conns {
	t.Helper()
	proxy := natsjstest.StartProxy(t, natsjstest.StartWithoutJetStream(t))
	settings := natsunittest.Settings(t, natsunittest.OptionsOf(proxy.URL(), natsjstest.WriteCreds(t), testInstance))
	conn := natsunittest.DialOnce(t, settings)
	proxy.AnswerNoFlushFromNow()
	return &Conns{
		conn:        conn,
		stopping:    make(chan struct{}),
		cancelProbe: func() {},
		sup:         rolestacktest.Idle(),
		logger:      logtest.Logger(logs),
	}
}

func TestAGoodbyeOutOfTimeIsAWarningNotAFailure(t *testing.T) {
	tests := []struct {
		name string
		args func(conns *Conns, ctx context.Context) error
	}{
		{
			name: "at the stop",
			args: (*Conns).Stop,
		},
		{
			name: "at the sever",
			args: (*Conns).Sever,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			conns := unansweredConns(t, logs)

			err := tt.args(conns, t.Context())
			if err != nil {
				t.Errorf("the conn layer ended with %v, want nil", err)
			}

			natsunittest.AssertPublishCut(t, logs)
			for _, link := range conns.conn.Links() {
				<-link.Closed
			}
		})
	}
}

func quietConns(t *testing.T, waits func(ctx context.Context, name string) (bool, error)) *Conns {
	t.Helper()
	link := func(role string) *natsjs.Link {
		closed := make(chan struct{})
		return &natsjs.Link{
			Role: role,
			NATS: natsjstest.ConnectSilent(t, nats.ClosedHandler(func(*nats.Conn) {
				close(closed)
			})).NATS,
			Closed: closed,
		}
	}
	return &Conns{
		conn: &natsjs.Conn{
			Publish: link("publish"),
			Feed:    link("feed"),
			Control: link("control"),
		},
		stopping:    make(chan struct{}),
		cancelProbe: func() {},
		sup: &rolestacktest.Supervised{
			Waits: waits,
		},
		logger: logtest.Logger(&logtest.Buffer{}),
	}
}

func TestTheStopWaitsForTheProbeShortlyBeforeTheCloseAndFullyAfterIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var budgets []time.Duration
		conns := quietConns(t, func(ctx context.Context, _ string) (bool, error) {
			deadline, _ := ctx.Deadline()
			budgets = append(budgets, time.Until(deadline))
			return false, nil
		})

		err := conns.Stop(t.Context())
		if err != nil {
			t.Errorf("Stop = %v, want nil", err)
		}

		difftest.Assert(t, "waits", []time.Duration{100 * time.Millisecond, 500 * time.Millisecond}, budgets)
	})
}

func TestTheStopReportsTheErrorOfTheProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probeFailed := errors.New("the probe failed")
		conns := quietConns(t, func(context.Context, string) (bool, error) {
			return true, probeFailed
		})

		if err := conns.Stop(t.Context()); !errors.Is(err, probeFailed) {
			t.Errorf("Stop = %v, want the error of the probe", err)
		}
	})
}

func TestAFailedSaveWithAnUnclosedLinkStaysAFailure(t *testing.T) {
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	proxy := natsjstest.StartProxy(t, rightstest.StartNATS(t, singleNode).URLs()[0])
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	conn, _ := connLayerOf(t, probedOptions(t, proxy.URL()), rights.ProcessorName, life, logtest.Logger(logs))
	saving := &rolestacktest.Layer{
		Name:    "saving",
		StopErr: errors.New("the save failed"),
	}
	stack := rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn, saving.Build(&logtest.EventLog{})},
	}, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	proxy.AnswerNoFlushFromNow()

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitFailure, logs)
	waittest.Eventually(t, "the publish link is closed by force",
		logtest.LineWith(t, logs, natsjs.EventClosedByForce, "connection", "publish"))
	failed := logs.Event(t, "lifecycle.stop_failed")
	if layers, _ := failed["layers"].([]any); !slices.Contains(layers, any("saving")) {
		t.Errorf("failed layers = %v, want the one that did not save", layers)
	}
}

func TestASeveredConnectionWaitsForItsStopInsteadOfExiting(t *testing.T) {
	url := natsjstest.StartWithoutJetStream(t)
	severed := &Conns{
		conn:     dialTest(t, url),
		stopping: make(chan struct{}),
	}
	watched := make(chan error, 1)
	go func() {
		watched <- severed.watch()
	}()

	if err := severed.Sever(t.Context()); err != nil {
		t.Fatalf("sever: %v", err)
	}
	select {
	case err := <-watched:
		t.Fatalf("the watch exited with %v before the stop, want it waiting", err)
	case <-time.After(rolestacktest.SettleTime * 10):
	}
	close(severed.stopping)
	if err := <-watched; err != nil {
		t.Errorf("watch after the stop = %v, want nil", err)
	}
	if closed := severed.claimClosedBefore(); closed != nil {
		t.Errorf("the stop claims a close the sever already owns: %s", closed.NATS.Opts.Name)
	}
}

func TestALinkClosedBeforeTheSeverIsReportedOnceByTheWatch(t *testing.T) {
	url := natsjstest.StartWithoutJetStream(t)
	severed := &Conns{
		conn:     dialTest(t, url),
		stopping: make(chan struct{}),
	}
	severed.conn.Feed.NATS.Close()
	watched := severed.watch()

	if err := severed.Sever(t.Context()); err != nil {
		t.Fatalf("sever: %v", err)
	}
	close(severed.stopping)
	if !errors.Is(watched, errConnectionClosed) {
		t.Errorf("watch = %v, want the closed link reported", watched)
	}
	if closed := severed.claimClosedBefore(); closed != nil {
		t.Errorf("the stop reports %s a second time", closed.NATS.Opts.Name)
	}
}

func TestALinkClosedJustBeforeTheSeverKeepsItsCause(t *testing.T) {
	url := natsjstest.StartWithoutJetStream(t)
	severed := &Conns{
		conn:     dialTest(t, url),
		stopping: make(chan struct{}),
	}
	severed.conn.Feed.NATS.Close()
	<-severed.conn.Feed.Closed

	err := severed.Sever(t.Context())

	if !errors.Is(err, errConnectionClosed) {
		t.Errorf("sever = %v, want the link closed outside any stop named", err)
	}
}

const (
	jitterSamples = 1000
	jitteredDelay = 10 * time.Second
)

func TestTheDialReminderWarnsAsConnecting(t *testing.T) {
	logs := &logtest.Buffer{}
	remindedAt := time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)
	began := remindedAt.Add(-2 * rolestack.WaitReportPeriod)
	dials := newDialWait(began)
	dials.Next = began

	dials.Remind(t.Context(), logtest.Logger(logs), remindedAt)

	want := []map[string]any{
		{
			"state": string(rolestack.StateConnecting),
			"level": logtest.LevelWarn,
		},
	}
	difftest.Assert(t, "reminders", want, logtest.Picked(logs.All(t, rolestack.EventStillWaiting), "state", "level"))
}

func TestTheRetryJitterSpreadsBothWaysWithinAFifth(t *testing.T) {
	lowest := jitteredDelay
	highest := jitteredDelay

	for range jitterSamples {
		delay := jitter(jitteredDelay)
		lowest = min(lowest, delay)
		highest = max(highest, delay)
	}

	got := []bool{
		lowest < jitteredDelay,
		lowest >= jitteredDelay*4/5,
		highest > jitteredDelay,
		highest <= jitteredDelay*6/5,
	}
	if diff := cmp.Diff([]bool{true, true, true, true}, got); diff != "" {
		t.Errorf("below, within the low bound, above, within the high bound (-want +got):\n%s; lowest %v, highest %v",
			diff, lowest, highest)
	}
}

const (
	guardSubject = "guard.write"
	guardUser    = "guarded"
)

type guardArgs struct {
	denied bool
}

type guardWant struct {
	Ready  bool
	Events int
}

func deniedGuard(denied bool) func(*server.Options) {
	return func(options *server.Options) {
		if !denied {
			return
		}
		options.Users = []*server.User{
			{
				Username: guardUser,
				Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{
						Deny: []string{guardSubject},
					},
				},
			},
		}
		options.NoAuthUser = guardUser
	}
}

func TestTheLastWriteProbeSetsReadinessAndReportsAnOpenWrite(t *testing.T) {
	tests := []struct {
		name string
		args guardArgs
		want guardWant
	}{
		{
			name: "an open write is reported and not ready",
			want: guardWant{
				Events: 1,
			},
		},
		{
			name: "a denied write is ready and silent",
			args: guardArgs{
				denied: true,
			},
			want: guardWant{
				Ready: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := natsjstest.StartWithoutJetStream(t, deniedGuard(tt.args.denied))
			logs := &logtest.Buffer{}
			unit := newConns(&ConnConfig{
				Clock:  clock.System{},
				Logger: logtest.Logger(logs),
			}, rights.Duties{}, rolestack.NewLifecycle(logtest.Logger(logs)))
			unit.conn = dialTest(t, url)
			unit.guards = func(natsjs.ProbeScope) []natsjs.ProbeTarget {
				return []natsjs.ProbeTarget{
					natsjs.PublishGuard(guardSubject, nil, nil),
				}
			}

			unit.guardLink(t.Context(), unit.conn.Feed)

			got := guardWant{
				Ready:  unit.ready(),
				Events: len(logs.All(t, selfalert.NATSWriteNotDenied)),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("after the probe (-want +got):\n%s", diff)
			}
		})
	}
}

func TestADeniedWriteWithAnUnansweredProbeIsNotReady(t *testing.T) {
	url := natsjstest.StartWithoutJetStream(t, deniedGuard(true))
	logs := &logtest.Buffer{}
	unit := newConns(&ConnConfig{
		Clock:  clock.System{},
		Logger: logtest.Logger(logs),
	}, rights.Duties{}, rolestack.NewLifecycle(logtest.Logger(logs)))
	unit.conn = dialTest(t, url)
	unit.guards = func(natsjs.ProbeScope) []natsjs.ProbeTarget {
		return []natsjs.ProbeTarget{
			natsjs.PublishGuard(guardSubject, nil, nil),
		}
	}
	unit.guardLink(t.Context(), unit.conn.Feed)
	answered := unit.ready()

	unit.conn.Publish.UnresolvedStreak.Store(1)

	difftest.Assert(t, "ready answered, then unanswered", []bool{true, false}, []bool{answered, unit.ready()})
}
