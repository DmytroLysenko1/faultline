package tokensunit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
)

const (
	runExitWithin = 30 * time.Millisecond
	runExitNever  = time.Hour
)

type exitReportingSupervisor struct {
	exited chan struct{}
}

func (s *exitReportingSupervisor) Spawn(string, func() error) {}

func (s *exitReportingSupervisor) Wait(ctx context.Context, _ string) (bool, error) {
	select {
	case <-s.exited:
		return true, nil
	case <-ctx.Done():
		return false, nil
	}
}

type stopOutcome struct {
	Err              error
	ReturnedAfterRun bool
}

func testGuard() (rolestack.Layer, *Guard) {
	logger := logtest.Logger(&logtest.Buffer{})
	return DirectoryLayer(nil, &Config{
		Tenant:    tenanttest.Tenant,
		APIPrefix: natsjs.LocalAPIPrefix,
		Clock:     clock.System{},
		Logger:    logger,
	}, rolestack.NewLifecycle(logger))
}

func TestTheDirectoryContributesTheSnapshotPin(t *testing.T) {
	layer, _ := testGuard()

	want := []any{"token directory", int64(864 << 10)}
	got := layer.Contributions()

	difftest.Assert(t, "the two snapshots pinned in natsjs/tokens", want, []any{got[0].Name, got[0].Bytes})
}

func TestTheDirectoryLayerKeepsItsNamesAndBudget(t *testing.T) {
	layer, _ := testGuard()

	want := []any{"directory", []string{"directory"}, 100 * time.Millisecond}

	difftest.Assert(t, "name, components and stop budget", want, []any{layer.Name, layer.Components, layer.StopBudget})
}

func TestTheDirectoryReportsNothingBeforeItStarts(t *testing.T) {
	layer, guard := testGuard()

	sample := selfalert.Sample{}
	layer.Sample(t.Context(), &sample)
	authenticator, err := guard.Authenticator()

	difftest.Assert(t, "no groups of its own", true, layer.StatsGroups == nil)
	difftest.Assert(t, "tokens group before the start", slog.Attr{}, guard.TokensGroup(t.Context()))
	difftest.Assert(t, "sample before the start", selfalert.Sample{}, sample)
	difftest.Assert(t, "authenticator before the start", []any{true, true}, []any{
		authenticator == nil,
		errors.Is(err, ErrNotStarted),
	})
}

func TestTheGuardServesTheOneAuthenticatorItBuiltWithItsClock(t *testing.T) {
	_, guard := testGuard()
	built, err := guard.build(&tokens.Directory{})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	guard.started.Store(built)

	first, firstErr := guard.Authenticator()
	second, secondErr := guard.Authenticator()

	difftest.Assert(t, "the readiness authenticator served twice", []any{true, true, nil, nil}, []any{
		first == built.authenticator,
		second == built.authenticator,
		firstErr,
		secondErr,
	})
}

func TestAGuardWithoutAClockFailsItsAuthenticatorStage(t *testing.T) {
	_, guard := testGuard()
	guard.Options.Clock = nil

	built, err := guard.build(&tokens.Directory{})

	stage, _ := errors.AsType[*rolestack.StageError](err)
	difftest.Assert(t, "no guard state and the authenticator stage", []any{true, stageAuthenticator}, []any{
		built == nil,
		stage.Stage,
	})
}

func TestTheDirectoryUsesTheDefaultOptionsWithItsPrefix(t *testing.T) {
	_, guard := testGuard()

	want := tokens.DefaultDirectoryOptions()

	difftest.Assert(t, "reload, retry and prefix", []any{want.ReloadInterval, want.RetryEvery, natsjs.LocalAPIPrefix}, []any{
		guard.Options.ReloadInterval,
		guard.Options.RetryEvery,
		guard.Options.APIPrefix,
	})
}

func TestEveryTokenWaitNamesItsReason(t *testing.T) {
	tests := []struct {
		name string
		args error
		want []any
	}{
		{
			name: "no bucket",
			args: fmt.Errorf("open: %w", tokens.ErrBucketMissing),
			want: []any{"bucket_missing", true},
		},
		{
			name: "no leader",
			args: fmt.Errorf("open: %w", tokens.ErrNoLeader),
			want: []any{"bucket_leaderless", true},
		},
		{
			name: "no quorum",
			args: fmt.Errorf("open: %w", tokens.ErrNoQuorum),
			want: []any{"bucket_quorumless", true},
		},
		{
			name: "a stream without a known reason",
			args: fmt.Errorf("open: %w", context.DeadlineExceeded),
			want: []any{"jetstream_unavailable", true},
		},
		{
			name: "a failure that is no wait",
			args: signaltest.ErrSignal,
			want: []any{"", false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, waiting := waitReasonOf(tt.args)

			difftest.Assert(t, "reason and wait", tt.want, []any{reason, waiting})
		})
	}
}

func TestTheDirectoryStatsFillTheAuthSample(t *testing.T) {
	type args struct {
		stats tokens.DirectoryStats
		fresh bool
	}
	tests := []struct {
		name string
		args args
		want selfalert.Sample
	}{
		{
			name: "a fresh directory without trouble",
			args: args{
				stats: tokens.DirectoryStats{
					Checks: 9,
				},
				fresh: true,
			},
			want: selfalert.Sample{},
		},
		{
			name: "a stale directory alone",
			args: args{},
			want: selfalert.Sample{
				TokensStale: true,
			},
		},
		{
			name: "a regressed bucket alone",
			args: args{
				stats: tokens.DirectoryStats{
					Regressed: true,
				},
				fresh: true,
			},
			want: selfalert.Sample{
				TokensRegressed: true,
			},
		},
		{
			name: "a bucket that blocks revocation alone",
			args: args{
				stats: tokens.DirectoryStats{
					RevokeBlocked: true,
				},
				fresh: true,
			},
			want: selfalert.Sample{
				RevokeBlocked: true,
			},
		},
		{
			name: "a drifted bucket alone",
			args: args{
				stats: tokens.DirectoryStats{
					ConfigDrift: true,
				},
				fresh: true,
			},
			want: selfalert.Sample{
				BucketDrift: true,
			},
		},
		{
			name: "epoch changes and mass revokes counted apart",
			args: args{
				stats: tokens.DirectoryStats{
					EpochChanges: 3,
					MassRevokes:  2,
				},
				fresh: true,
			},
			want: selfalert.Sample{
				EpochChanges: 3,
				MassRevokes:  2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := selfalert.Sample{}
			fillSample(&got, &tt.args.stats, tt.args.fresh)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheDirectoryStopWaitsForItsRunWithinTheGrace(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want stopOutcome
	}{
		{
			name: "a run that ends soon after the cancel",
			args: runExitWithin,
			want: stopOutcome{
				ReturnedAfterRun: true,
			},
		},
		{
			name: "a run that outlives the grace",
			args: runExitNever,
			want: stopOutcome{
				Err: ctxtime.ErrStepAbandoned,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runCtx, cancel := context.WithCancel(t.Context())
				sup := &exitReportingSupervisor{
					exited: make(chan struct{}),
				}
				var ran atomic.Bool
				go func() {
					<-runCtx.Done()
					timer := time.NewTimer(tt.args)
					defer timer.Stop()
					select {
					case <-timer.C:
						ran.Store(true)
						close(sup.exited)
					case <-t.Context().Done():
					}
				}()
				guard := &Guard{
					refresh: refresh{
						sup:    sup,
						cancel: cancel,
					},
				}
				stopCtx, stopCancel := context.WithTimeout(t.Context(), guard.layer().StopBudget)
				defer stopCancel()
				err := guard.Stop(stopCtx)
				got := stopOutcome{
					Err:              err,
					ReturnedAfterRun: ran.Load(),
				}
				if !errors.Is(got.Err, tt.want.Err) || got.ReturnedAfterRun != tt.want.ReturnedAfterRun {
					t.Errorf("stop = %+v, want %+v", got, tt.want)
				}
			})
		})
	}
}

func TestAGuardThatNeverStartedStopsAtOnce(t *testing.T) {
	_, guard := testGuard()

	difftest.Assert(t, "stop error", nil, guard.Stop(t.Context()))
}
