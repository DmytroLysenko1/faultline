package natsjs_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	proberUser       = "prober"
	proberPassword   = "prober"
	guardDenied      = "guard.denied"
	guardAnswered    = "guard.answered"
	guardNobody      = "guard.nobody"
	guardSilent      = "guard.silent"
	foreignDenied    = "foreign.denied"
	guardedStream    = "KV_guarded"
	silentBudget     = 300 * time.Millisecond
	accountMove      = "$JS.API.ACCOUNT.STREAM.MOVE.$G." + guardedStream
	accountCancel    = "$JS.API.ACCOUNT.STREAM.CANCEL_MOVE.$G." + guardedStream
	unscopedMove     = "$JS.API.ACCOUNT.STREAM.MOVE.zz-probe." + guardedStream
	unscopedCancel   = "$JS.API.ACCOUNT.STREAM.CANCEL_MOVE.zz-probe." + guardedStream
	answeredResponse = "fine"
)

type prober struct {
	cluster *natsjstest.Cluster
	link    *natsjs.Link
	logs    *logtest.Buffer
	admin   *nats.Conn
}

func startProber(t *testing.T, nodes int, denied ...string) *prober {
	t.Helper()
	cluster := natsjstest.Start(t, nodes, func(options *server.Options) {
		options.Users = []*server.User{
			{
				Username: proberUser,
				Password: proberPassword,
				Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{
						Deny: denied,
					},
				},
			},
			{
				Username: permittedUser,
				Password: permittedPassword,
			},
		}
	})
	logs := &logtest.Buffer{}
	options := optionsFor(t, userURLs(cluster, proberUser, proberPassword))
	admin, err := nats.Connect(strings.Join(userURLs(cluster, permittedUser, permittedPassword), ","))
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	t.Cleanup(admin.Close)
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	return &prober{
		cluster: cluster,
		link:    natsunittest.DialSettings(t, natsjs.UnvalidatedSettings(*options).WithLogger(logger)).Publish,
		logs:    logs,
		admin:   admin,
	}
}

func userURLs(cluster *natsjstest.Cluster, user, password string) []string {
	urls := make([]string, 0, len(cluster.URLs()))
	for _, url := range cluster.URLs() {
		urls = append(urls, "nats://"+user+":"+password+"@"+strings.TrimPrefix(url, "nats://"))
	}
	return urls
}

func (p *prober) answer(t *testing.T, subject string) {
	t.Helper()
	subscription, err := p.admin.Subscribe(subject, func(msg *nats.Msg) {
		if err := msg.Respond([]byte(answeredResponse)); err != nil {
			t.Errorf("respond: %v", err)
		}
	})
	p.subscribed(t, subscription, err)
}

func (p *prober) silence(t *testing.T) {
	t.Helper()
	subscription, err := p.admin.Subscribe(guardSilent, func(_ *nats.Msg) {})
	p.subscribed(t, subscription, err)
}

func (p *prober) subscribed(t *testing.T, subscription *nats.Subscription, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	t.Cleanup(func() {
		if err := subscription.Unsubscribe(); err != nil {
			t.Errorf("unsubscribe: %v", err)
		}
	})
	if err := p.admin.Flush(); err != nil {
		t.Fatalf("flush admin: %v", err)
	}
}

func (p *prober) probe(t *testing.T, budget time.Duration, subjects ...string) (natsjs.WriteProbe, error) {
	t.Helper()
	return p.probeTargets(t, budget, publishGuards(subjects))
}

func publishGuards(subjects []string) []natsjs.ProbeTarget {
	return lo.Map(subjects, func(subject string, _ int) natsjs.ProbeTarget {
		return natsjs.PublishGuard(subject, nil, nil)
	})
}

func (p *prober) probeTargets(t *testing.T, budget time.Duration, targets []natsjs.ProbeTarget) (natsjs.WriteProbe, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	return natsjs.ProbeWriteDenied(ctx, p.link, targets)
}

type gauges struct {
	WriteNotDenied       uint64
	WriteProbes          uint64
	WriteProbeUnresolved uint64
	UnresolvedStreak     uint64
}

func gaugesOf(link *natsjs.Link) gauges {
	return gauges{
		WriteNotDenied:       link.WriteNotDenied.Load(),
		WriteProbes:          link.WriteProbes.Load(),
		WriteProbeUnresolved: link.WriteProbeUnresolved.Load(),
		UnresolvedStreak:     link.UnresolvedStreak.Load(),
	}
}

func TestEachTargetEndsInOneOutcome(t *testing.T) {
	p := startProber(t, singleNode, guardDenied)
	p.answer(t, guardAnswered)
	p.silence(t)

	probe, err := p.probe(t, natsjs.ProbeBudget, guardDenied, guardAnswered, guardNobody, guardSilent)

	want := natsjs.WriteProbe{
		Open: []string{
			guardAnswered,
			guardNobody,
		},
		Unresolved: []string{
			guardSilent,
		},
	}
	if diff := cmp.Diff(want, probe); diff != "" {
		t.Errorf("outcomes (-want +got):\n%s", diff)
	}
	if !errors.Is(err, natsjs.ErrWriteNotDenied) {
		t.Errorf("err = %v, want an open target to be ErrWriteNotDenied", err)
	}
}

func TestADeniedAndSilentRunIsUnresolvedNotOpen(t *testing.T) {
	p := startProber(t, singleNode, guardDenied)
	p.silence(t)

	probe, err := p.probe(t, natsjs.ProbeBudget, guardDenied, guardSilent)

	want := natsjs.WriteProbe{
		Unresolved: []string{
			guardSilent,
		},
	}
	if diff := cmp.Diff(want, probe); diff != "" {
		t.Errorf("outcomes (-want +got):\n%s", diff)
	}
	if err == nil || errors.Is(err, natsjs.ErrWriteNotDenied) {
		t.Errorf("err = %v, want an unresolved run that does not claim an open write", err)
	}
}

func TestAFullyDeniedRunEndsBeforeItsBudget(t *testing.T) {
	tests := []struct {
		name     string
		subjects []string
	}{
		{
			name: "every target denied",
			subjects: []string{
				guardDenied,
				guardNobody,
			},
		},
		{
			name: "no targets",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := startProber(t, singleNode, guardDenied, guardNobody)
			budget, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
			defer cancel()

			probe, err := natsjs.ProbeWriteDenied(budget, p.link, publishGuards(tt.subjects))

			if budget.Err() != nil {
				t.Errorf("the run lasted its whole budget of %s, want it to end with the last denial", natsjstest.SettleWithin)
			}
			if err != nil {
				t.Errorf("ProbeWriteDenied = %v, want every target denied", err)
			}
			if diff := cmp.Diff(natsjs.WriteProbe{}, probe); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnreadableScopeIsAnUnresolvedRun(t *testing.T) {
	tests := []struct {
		name     string
		budget   time.Duration
		denied   []string
		canceled bool
		userInfo []byte
		maxSent  uint64
		want     gauges
		wantErr  error
	}{
		{
			name:    "the budget ran out",
			budget:  silentBudget,
			denied:  []string{natsjs.UserInfoSubject},
			maxSent: 1,
			want: gauges{
				WriteProbes:          1,
				WriteProbeUnresolved: 1,
				UnresolvedStreak:     1,
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name:     "user info names no account",
			budget:   natsjstest.SettleWithin,
			userInfo: []byte(`{}`),
			maxSent:  1,
			want: gauges{
				WriteProbes:          1,
				WriteProbeUnresolved: 1,
				UnresolvedStreak:     1,
			},
			wantErr: natsjs.ErrProbeScope,
		},
		{
			name:     "the start was canceled",
			budget:   natsjstest.SettleWithin,
			canceled: true,
			want:     gauges{},
			wantErr:  context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := startProber(t, threeNodes, tt.denied...)
			link := p.linkAnswering(t, tt.userInfo)
			budget, stop := context.WithTimeout(t.Context(), tt.budget)
			defer stop()
			if tt.canceled {
				stop()
			}

			sentBefore := link.NATS.Stats().OutMsgs

			_, err := natsjs.ProbeLink(budget, link, deniedGuard)

			if sent := link.NATS.Stats().OutMsgs - sentBefore; sent > tt.maxSent {
				t.Errorf("%d messages sent, want at most %d: no probe follows an unreadable scope", sent, tt.maxSent)
			}
			if !errors.Is(err, tt.wantErr) || errors.Is(err, natsjs.ErrWriteNotDenied) {
				t.Errorf("ProbeLink = %v, want %v and no open write", err, tt.wantErr)
			}
			if late := errors.Is(err, context.DeadlineExceeded); late != errors.Is(tt.wantErr, context.DeadlineExceeded) {
				t.Errorf("ProbeLink = %v, ended by its budget %t, want %v", err, late, tt.wantErr)
			}
			assertDiff(t, "gauges", tt.want, gaugesOf(link))
		})
	}
}

func (p *prober) linkAnswering(t *testing.T, userInfo []byte) *natsjs.Link {
	t.Helper()
	if userInfo == nil {
		return p.link
	}
	proxy := natsjstest.StartProxy(t, p.cluster.URLs()[0])
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == natsjs.UserInfoSubject {
			return natsjstest.Answer(userInfo)
		}
		return natsjstest.Forward()
	})
	url := strings.Replace(proxy.URL(), "://", "://"+proberUser+":"+proberPassword+"@", 1)
	return natsunittest.DialSettings(t, natsjs.UnvalidatedSettings(*optionsFor(t, []string{url}))).Publish
}

func deniedGuard(_ natsjs.ProbeScope) []natsjs.ProbeTarget {
	return []natsjs.ProbeTarget{
		natsjs.PublishGuard(guardDenied, nil, nil),
	}
}

func TestExpectedViolationsAreNotLoggedOrCounted(t *testing.T) {
	p := startProber(t, singleNode, guardDenied, guardNobody, foreignDenied)

	if _, err := p.probe(t, natsjs.ProbeBudget, guardDenied, guardNobody); err != nil {
		t.Fatalf("ProbeWriteDenied: %v", err)
	}
	assertDiff(t, "async errors after the probe", uint64(0), p.link.AsyncErrors.Load())
	assertDiff(t, "nats.error lines after the probe", 0, len(p.logs.All(t, "nats.error")))

	if err := p.link.NATS.Publish(foreignDenied, nil); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := p.link.NATS.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	waittest.Eventually(t, "a foreign violation counted and logged", func() bool {
		return p.link.AsyncErrors.Load() == 1 && len(p.logs.All(t, "nats.error")) == 1
	})
}

func TestAnOpenMoveNeverPassesTheProbe(t *testing.T) {
	tests := []struct {
		name  string
		nodes int
		want  natsjs.WriteProbe
	}{
		{
			name:  "single node",
			nodes: singleNode,
			want: natsjs.WriteProbe{
				Unresolved: []string{
					unscopedMove,
					unscopedCancel,
				},
			},
		},
		{
			name:  "three nodes",
			nodes: threeNodes,
			want: natsjs.WriteProbe{
				Open: []string{
					accountMove,
					accountCancel,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := startProber(t, tt.nodes, guardDenied)
			ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
			defer cancel()
			scope, err := natsjs.ScopeOf(ctx, p.link)
			if err != nil {
				t.Fatalf("ScopeOf: %v", err)
			}
			targets := append(
				[]natsjs.ProbeTarget{natsjs.PublishGuard(guardDenied, nil, nil)},
				natsjs.AccountGuards(scope.Account, guardedStream)...,
			)

			probe, _ := p.probeTargets(t, natsjs.ProbeBudget, targets)

			if diff := cmp.Diff(tt.want, probe); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnresolvedRunKeepsTheLastGauge(t *testing.T) {
	p := startProber(t, singleNode, guardDenied)
	p.silence(t)

	_, openErr := p.probe(t, natsjs.ProbeBudget, guardDenied, guardNobody)
	afterOpen := gaugesOf(p.link)
	_, unresolvedErr := p.probe(t, silentBudget, guardSilent)
	afterUnresolved := gaugesOf(p.link)

	if !errors.Is(openErr, natsjs.ErrWriteNotDenied) || unresolvedErr == nil {
		t.Fatalf("runs = %v, %v, want an open run and then an unresolved one", openErr, unresolvedErr)
	}
	want := []gauges{
		{
			WriteNotDenied: 1,
			WriteProbes:    1,
		},
		{
			WriteNotDenied:       1,
			WriteProbes:          2,
			WriteProbeUnresolved: 1,
			UnresolvedStreak:     1,
		},
	}
	if diff := cmp.Diff(want, []gauges{afterOpen, afterUnresolved}); diff != "" {
		t.Errorf("gauges after each run (-want +got):\n%s", diff)
	}
}

func TestAFinalRunEndsTheUnresolvedStreak(t *testing.T) {
	p := startProber(t, singleNode, guardDenied)
	p.silence(t)

	for range 2 {
		if _, err := p.probe(t, silentBudget, guardSilent); err == nil {
			t.Fatalf("a silent target resolved")
		}
	}
	streak := gaugesOf(p.link)
	if _, err := p.probe(t, natsjs.ProbeBudget, guardDenied); err != nil {
		t.Fatalf("ProbeWriteDenied: %v", err)
	}

	want := []gauges{
		{
			WriteProbes:          2,
			WriteProbeUnresolved: 2,
			UnresolvedStreak:     2,
		},
		{
			WriteProbes:          3,
			WriteProbeUnresolved: 2,
		},
	}
	if diff := cmp.Diff(want, []gauges{streak, gaugesOf(p.link)}); diff != "" {
		t.Errorf("gauges (-want +got):\n%s", diff)
	}
}

func TestAnOpenRunAfterADeniedOneRaisesTheGauge(t *testing.T) {
	p := startProber(t, singleNode, guardDenied)

	if _, err := p.probe(t, natsjs.ProbeBudget, guardDenied); err != nil {
		t.Fatalf("ProbeWriteDenied: %v", err)
	}
	denied := gaugesOf(p.link).WriteNotDenied
	_, err := p.probe(t, natsjs.ProbeBudget, guardNobody, guardAnswered)

	if !errors.Is(err, natsjs.ErrWriteNotDenied) {
		t.Errorf("err = %v, want ErrWriteNotDenied", err)
	}
	if diff := cmp.Diff([]uint64{0, 2}, []uint64{denied, gaugesOf(p.link).WriteNotDenied}); diff != "" {
		t.Errorf("WriteNotDenied after a denied and an open run (-want +got):\n%s", diff)
	}
}

func assertDiff[T any](t *testing.T, what string, want, got T) {
	t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("%s (-want +got):\n%s", what, diff)
	}
}
