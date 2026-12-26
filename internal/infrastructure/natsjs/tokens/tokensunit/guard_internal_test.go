package tokensunit

import (
	"context"
	"errors"
	"fmt"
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

func TestTheDirectoryHandsOutNoAuthenticatorBeforeItStarts(t *testing.T) {
	layer, guard := testGuard()

	authenticator, err := guard.Authenticator()

	difftest.Assert(t, "no groups of its own", true, layer.StatsGroups == nil)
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
			args: fmt.Errorf("open: %w", natsjs.ErrNoLeader),
			want: []any{"bucket_leaderless", true},
		},
		{
			name: "no quorum",
			args: fmt.Errorf("open: %w", natsjs.ErrNoQuorum),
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

func answeredJustNow(now time.Time) func(time.Time) bool {
	return func(at time.Time) bool {
		return at.Equal(now)
	}
}

func answeredAt(at time.Time, stats tokens.DirectoryStats) tokens.DirectoryStats {
	stats.ConfigReadAt, stats.StateReadAt = at, at
	return stats
}

func TestTheDirectoryStatsFillTheAuthSample(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tests := []struct {
		name string
		args tokens.DirectoryStats
		want selfalert.Sample
	}{
		{
			name: "a fresh directory without trouble",
			args: tokens.DirectoryStats{
				Checks: 9,
			},
			want: selfalert.Sample{
				TokenBucket: &selfalert.TokenBucket{},
				TokenEpoch:  &selfalert.TokenEpoch{},
				TokenGrants: &selfalert.TokenGrants{},
			},
		},
		{
			name: "a regressed bucket alone",
			args: tokens.DirectoryStats{
				Regressed: true,
			},
			want: selfalert.Sample{
				TokenBucket: &selfalert.TokenBucket{},
				TokenEpoch: &selfalert.TokenEpoch{
					Regressed: true,
				},
				TokenGrants: &selfalert.TokenGrants{},
			},
		},
		{
			name: "a bucket that blocks revocation alone",
			args: tokens.DirectoryStats{
				RevokeBlocked: true,
			},
			want: selfalert.Sample{
				TokenBucket: &selfalert.TokenBucket{
					RevokeBlocked: true,
				},
				TokenEpoch:  &selfalert.TokenEpoch{},
				TokenGrants: &selfalert.TokenGrants{},
			},
		},
		{
			name: "a drifted bucket alone",
			args: tokens.DirectoryStats{
				ConfigDrift: true,
			},
			want: selfalert.Sample{
				TokenBucket: &selfalert.TokenBucket{
					Drifted: true,
				},
				TokenEpoch:  &selfalert.TokenEpoch{},
				TokenGrants: &selfalert.TokenGrants{},
			},
		},
		{
			name: "epoch changes and mass revokes counted apart",
			args: tokens.DirectoryStats{
				EpochChanges: 3,
				MassRevokes:  2,
			},
			want: selfalert.Sample{
				TokenBucket: &selfalert.TokenBucket{},
				TokenEpoch: &selfalert.TokenEpoch{
					Changes: 3,
				},
				TokenGrants: &selfalert.TokenGrants{
					MassRevokes: 2,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := selfalert.Sample{
				Now: now,
			}
			tt.want.Now = now
			tt.want.Tokens = &selfalert.Tokens{}
			fillSample(&got, new(answeredAt(now, tt.args)), true, answeredJustNow(now))
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEachTokenAlertNeedsItsOwnCheck(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tooOld := now.Add(-time.Nanosecond)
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
			name: "everything answered recently",
			args: args{
				stats: answeredAt(now, tokens.DirectoryStats{}),
				fresh: true,
			},
			want: selfalert.Sample{
				Tokens:      &selfalert.Tokens{},
				TokenBucket: &selfalert.TokenBucket{},
				TokenEpoch:  &selfalert.TokenEpoch{},
				TokenGrants: &selfalert.TokenGrants{},
			},
		},
		{
			name: "nothing answered recently",
			args: args{
				stats: answeredAt(tooOld, tokens.DirectoryStats{
					Regressed:     true,
					RevokeBlocked: true,
					ConfigDrift:   true,
					EpochChanges:  1,
					MassRevokes:   1,
				}),
			},
			want: selfalert.Sample{
				Tokens: &selfalert.Tokens{
					Stale: true,
				},
			},
		},
		{
			name: "nothing ever answered",
			want: selfalert.Sample{
				Tokens: &selfalert.Tokens{
					Stale: true,
				},
			},
		},
		{
			name: "only the config answered",
			args: args{
				stats: tokens.DirectoryStats{
					ConfigReadAt: now,
					StateReadAt:  tooOld,
					ConfigDrift:  true,
				},
			},
			want: selfalert.Sample{
				Tokens: &selfalert.Tokens{
					Stale: true,
				},
				TokenBucket: &selfalert.TokenBucket{
					Drifted: true,
				},
			},
		},
		{
			name: "the config and the state answered but not the list",
			args: args{
				stats: answeredAt(now, tokens.DirectoryStats{
					Regressed: true,
				}),
			},
			want: selfalert.Sample{
				Tokens: &selfalert.Tokens{
					Stale: true,
				},
				TokenBucket: &selfalert.TokenBucket{},
				TokenEpoch: &selfalert.TokenEpoch{
					Regressed: true,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := selfalert.Sample{
				Now: now,
			}
			tt.want.Now = now
			fillSample(&got, &tt.args.stats, tt.args.fresh, answeredJustNow(now))
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheTokensGroupPrintsTheAgeOfEachAnsweredCheck(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tests := []struct {
		name string
		args tokens.DirectoryStats
		want map[string]any
	}{
		{
			name: "nothing answered yet",
			want: map[string]any{},
		},
		{
			name: "the config alone",
			args: tokens.DirectoryStats{
				ConfigReadAt: now.Add(-1500 * time.Millisecond),
			},
			want: map[string]any{
				"config_age_seconds": 1.5,
			},
		},
		{
			name: "the config and the state",
			args: tokens.DirectoryStats{
				ConfigReadAt: now.Add(-time.Second),
				StateReadAt:  now.Add(-2 * time.Second),
			},
			want: map[string]any{
				"config_age_seconds": float64(1),
				"state_age_seconds":  float64(2),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			printed := logtest.AttrValues(tokensGroup(&tt.args, now).Value.Group())
			got := logtest.PickedValues(printed, "config_age_seconds", "state_age_seconds")
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("ages (-want +got):\n%s", diff)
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
