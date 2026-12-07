package natsunit

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	eventAuthNotRequired     = "nats.auth_not_required"
	eventAuthProbeUnresolved = "nats.auth_probe_unresolved"
	eventPayloadLimit        = "nats.payload_limit"
	hintMaxPayload           = "raise max_payload on the NATS server to the need the error names"
	defaultMaxPayload        = 1 << 20
	readyWithin              = natsjs.RetryFirst*6/5 + natsjs.ProbeBudget
	clientVerified           = true
	clientUnverified         = false
	probeBudgetMargin        = time.Second
)

type authOutcome struct {
	Code  rolestack.ExitCode
	Lines []map[string]any
}

func authProof() string {
	return natsjs.ErrAuthUnproven.Error() + ": "
}

func authOutcomeOf(t *testing.T, options *natsjs.ConnOptions, event string, keys ...string) authOutcome {
	t.Helper()
	run := runConnOnly(t, options)
	return authOutcome{
		Code:  run.Code,
		Lines: logtest.Picked(run.Logs.All(t, event), keys...),
	}
}

func certifiedOptions(t *testing.T, mapped *natsjstest.Mapped, urls ...string) *natsjs.ConnOptions {
	t.Helper()
	return rightstest.Certified(t, rightstest.ConnOptions(t, rights.ProcessorName, urls...), mapped, rights.ProcessorName)
}

func silencedUserInfo(t *testing.T) *natsjs.ConnOptions {
	t.Helper()
	mapped := natsjstest.NewMapped(t)
	denied := natsjstest.PublishDeniedFor(rights.ProcessorName, natsjs.UserInfoSubject)
	url := mapped.Start(t, clientVerified, rightstest.MappedRoles, denied)
	return certifiedOptions(t, mapped, url)
}

func TestACertificateRoleProvesTheServerMapsIt(t *testing.T) {
	type args struct {
		options func(t *testing.T, mapped *natsjstest.Mapped) *natsjs.ConnOptions
	}
	tests := []struct {
		name    string
		args    args
		want    authOutcome
		wantErr error
	}{
		{
			name: "A: no verify and a password user as no_auth_user exits 2, identity not mapped",
			args: args{
				options: func(t *testing.T, mapped *natsjstest.Mapped) *natsjs.ConnOptions {
					return certifiedOptions(t, mapped, mapped.Start(t, clientUnverified, rightstest.AppAsNoAuth))
				},
			},
			want: authOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"stage": connectingStage,
						"at":    "publish",
					},
				},
			},
		},
		{
			name: "D': verify without users exits 2, anonymous admitted",
			args: args{
				options: func(t *testing.T, mapped *natsjstest.Mapped) *natsjs.ConnOptions {
					return certifiedOptions(t, mapped, mapped.Start(t, clientVerified))
				},
			},
			want: authOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"stage": connectingStage,
						"at":    "publish",
					},
				},
			},
		},
		{
			name: "F: no system account exits 2, system account missing",
			args: args{
				options: func(t *testing.T, mapped *natsjstest.Mapped) *natsjs.ConnOptions {
					url := mapped.StartWithoutJetStream(t, rightstest.MappedRoles, rightstest.WithoutSystemAccount)
					return certifiedOptions(t, mapped, url)
				},
			},
			want: authOutcome{
				Code: rolestack.ExitConfig,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"stage": connectingStage,
						"at":    "publish",
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := tt.args.options(t, natsjstest.NewMapped(t))

			got := authOutcomeOf(t, options, eventAuthNotRequired, "level", "stage", "at")

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAClosedSecondURLLeavesTheIdentityUnresolved(t *testing.T) {
	type args struct {
		options func(t *testing.T, refused string) *natsjs.ConnOptions
	}
	tests := []struct {
		name    string
		args    args
		want    authOutcome
		wantErr error
	}{
		{
			name: "creds",
			args: args{
				options: func(t *testing.T, refused string) *natsjs.ConnOptions {
					served := rightstest.StartNATS(t, singleNode).URLs()[0]
					return rightstest.ConnOptions(t, rights.ProcessorName, served, refused)
				},
			},
		},
		{
			name: "a mapped certificate",
			args: args{
				options: func(t *testing.T, refused string) *natsjs.ConnOptions {
					mapped := natsjstest.NewMapped(t)
					return certifiedOptions(t, mapped, mapped.Start(t, clientVerified, rightstest.MappedRoles), refused)
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			refused := natsjstest.RefusedURL(t)

			got := authOutcomeOf(t, tt.args.options(t, refused), eventAuthProbeUnresolved, "level", "stage", "error")

			difftest.Assert(t, "outcome", authOutcome{
				Code: rolestack.ExitFailure,
				Lines: []map[string]any{
					{
						"level": logtest.LevelError,
						"stage": connectingStage,
						"error": authProof() + natsjstest.HostPort(t, refused) +
							": dial without identity: nats: no servers available for connection",
					},
				},
			}, got)
		})
	}
}

func TestAnUnansweredReprobeAfterAReconnectIsRetriedToReady(t *testing.T) {
	cluster := rightstest.StartOpened(t, nil)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	var dropNext atomic.Bool
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if !strings.HasPrefix(f.Subject, streamAPIPrefix) || !dropNext.CompareAndSwap(true, false) {
			return natsjstest.Forward()
		}
		return natsjstest.Drop()
	})
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	current, _ := connLayerOf(t, probedOptions(t, proxy.URL()), rights.ProcessorName, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{current},
	}, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	difftest.Assert(t, "ready before the reconnect", true, current.Ready())

	dropNext.Store(true)
	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "the unanswered re-probe", func() bool {
		return !current.Ready()
	})
	waittest.EventuallyWithin(t, "ready again", readyWithin, current.Ready)

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
}

func TestAnUnansweredUserInfoEndsTheStartWithinTheProbeBudget(t *testing.T) {
	options := silencedUserInfo(t)
	began := time.Now()

	got := authOutcomeOf(t, options, eventAuthProbeUnresolved, "level", "stage", "error")

	difftest.Assert(t, "outcome", authOutcome{
		Code: rolestack.ExitFailure,
		Lines: []map[string]any{
			{
				"level": logtest.LevelError,
				"stage": connectingStage,
				"error": authProof() + "publish: request " + natsjs.UserInfoSubject + ": " +
					context.DeadlineExceeded.Error(),
			},
		},
	}, got)
	if elapsed := time.Since(began); elapsed >= natsjs.ProbeBudget+probeBudgetMargin {
		t.Errorf("the start ended after %v, want within %v", elapsed, natsjs.ProbeBudget+probeBudgetMargin)
	}
}

func TestAStopDuringTheAuthProbeIsTheStopNotTheProbe(t *testing.T) {
	type args struct {
		stopped bool
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr error
	}{
		{
			name: "a stopped start reports the stop",
			args: args{
				stopped: true,
			},
			want:    natsexit.StageDial + ": " + authProof() + context.Canceled.Error(),
			wantErr: context.Canceled,
		},
		{
			name: "a running start reports the probe",
			want: natsexit.StageDial + ": " + authProof() + "publish: request " + natsjs.UserInfoSubject + ": " +
				context.DeadlineExceeded.Error(),
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			logs := &logtest.Buffer{}
			if tt.args.stopped {
				logs.StopOn = logtest.Marker{
					Text: natsjs.UserInfoSubject,
					Stop: cancel,
				}
			}
			options := silencedUserInfo(t)
			life := rolestack.NewLifecycle(logtest.Logger(logs))
			current, _ := connLayerOf(t, options, rights.ProcessorName, life, logtest.Logger(logs))

			err := current.Unit.Start(ctx, rolestacktest.Idle())
			stopErr := current.Unit.Stop(context.WithoutCancel(ctx))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("start = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("start (-want +got):\n%s", diff)
			}
			if stopErr != nil {
				t.Errorf("stop = %v, want nil", stopErr)
			}
		})
	}
}

func TestARoleBelowTheRecordLimitIsAConfigError(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, func(options *server.Options) {
		options.MaxPayload = defaultMaxPayload
	}).URLs()[0]

	got := authOutcomeOf(t, rightstest.ConnOptions(t, rights.ProcessorName, url), eventPayloadLimit, "level", "hint")

	difftest.Assert(t, "outcome", authOutcome{
		Code: rolestack.ExitConfig,
		Lines: []map[string]any{
			{
				"level": logtest.LevelError,
				"hint":  hintMaxPayload,
			},
		},
	}, got)
}
