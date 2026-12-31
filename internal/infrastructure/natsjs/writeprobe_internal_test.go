package natsjs

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/nats-io/nats.go"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	probedSubject  = "kv.guarded"
	foreignSubject = "kv.foreign"
	probedAccount  = "TEAM"
	ownInboxPrefix = "_INBOX.me"
)

func violation(direction, subject string) error {
	return fmt.Errorf("%w: Permissions Violation for %s to %q", nats.ErrPermissionViolation, direction, subject)
}

func begun(t *testing.T, targets ...ProbeTarget) (*Violations, *writeProbe) {
	t.Helper()
	violations := &Violations{}
	run, err := violations.begin(&nats.Conn{}, targets)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	return violations, run
}

func ended(t *testing.T, run *writeProbe) WriteProbe {
	t.Helper()
	probe, err := run.end()
	if err != nil {
		t.Fatalf("end: %v", err)
	}
	return probe
}

func TestAnInboxDenialTaintsOnlyTheRunItArrivedIn(t *testing.T) {
	tests := []struct {
		name    string
		earlier bool
		before  bool
		want    WriteProbe
		wantErr error
	}{
		{
			name:    "a denial while the run is open",
			before:  true,
			wantErr: ErrInboxPrefixDenied,
		},
		{
			name:    "a denial before the run began",
			earlier: true,
			want: WriteProbe{
				Unresolved: []string{
					probedSubject,
				},
			},
		},
		{
			name: "a denial after the run ended",
			want: WriteProbe{
				Unresolved: []string{
					probedSubject,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := &Violations{
				inboxPrefix: ownInboxPrefix,
			}
			denial := violation("Subscription", ownInboxPrefix+".abc.*")
			if tt.earlier {
				violations.consume(denial)
			}
			run, err := violations.begin(&nats.Conn{}, []ProbeTarget{PublishGuard(probedSubject, nil, nil)})
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if tt.before {
				violations.consume(denial)
			}

			got, err := run.end()
			violations.consume(denial)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestALateAnswerDoesNotOverturnADenial(t *testing.T) {
	violations, run := begun(t, PublishGuard(probedSubject, nil, nil))

	consumed := violations.consume(violation("Publish", probedSubject))
	run.delivered(&nats.Msg{
		Subject: run.plan.inbox + ".0",
	})

	if !consumed {
		t.Errorf("the expected violation was not consumed")
	}
	probe := ended(t, run)
	if diff := cmp.Diff(WriteProbe{}, probe); diff != "" {
		t.Errorf("outcomes (-want +got):\n%s", diff)
	}
}

func TestOnlyAPendingPublishViolationIsConsumed(t *testing.T) {
	tests := []struct {
		name   string
		active bool
		err    error
		want   bool
	}{
		{
			name:   "the probed subject",
			active: true,
			err:    violation("Publish", probedSubject),
			want:   true,
		},
		{
			name:   "a foreign subject",
			active: true,
			err:    violation("Publish", foreignSubject),
			want:   false,
		},
		{
			name:   "a subscription to the probed subject",
			active: true,
			err:    violation("Subscription", probedSubject),
			want:   false,
		},
		{
			name:   "not a permission violation",
			active: true,
			err:    errors.New(`Violation for Publish to "kv.guarded"`),
			want:   false,
		},
		{
			name:   "no run",
			active: false,
			err:    violation("Publish", probedSubject),
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations, run := begun(t, PublishGuard(probedSubject, nil, nil))
			if !tt.active {
				ended(t, run)
			}

			if diff := cmp.Diff(tt.want, violations.consume(tt.err)); diff != "" {
				t.Errorf("consumed (-want +got):\n%s", diff)
			}
		})
	}
}

func TestASecondProbeOnALinkWaitsForTheFirst(t *testing.T) {
	violations, run := begun(t, PublishGuard(probedSubject, nil, nil))

	_, busy := violations.begin(&nats.Conn{}, nil)
	ended(t, run)
	_, free := violations.begin(&nats.Conn{}, nil)

	if !errors.Is(busy, errProbeBusy) {
		t.Errorf("begin while running = %v, want errProbeBusy", busy)
	}
	if free != nil {
		t.Errorf("begin after the end = %v, want nil", free)
	}
}

func TestTheVerdictNamesADeniedInboxThenAnOpenWrite(t *testing.T) {
	failed := errors.New("flush failed")
	tests := []struct {
		name    string
		probe   WriteProbe
		err     error
		wantErr error
	}{
		{
			name: "open and failed",
			probe: WriteProbe{
				Open: []string{
					probedSubject,
				},
			},
			err:     failed,
			wantErr: ErrWriteNotDenied,
		},
		{
			name: "open and the inbox denied",
			probe: WriteProbe{
				Open: []string{
					probedSubject,
				},
			},
			err:     ErrInboxPrefixDenied,
			wantErr: ErrInboxPrefixDenied,
		},
		{
			name:    "failed",
			err:     failed,
			wantErr: failed,
		},
		{
			name: "unresolved",
			probe: WriteProbe{
				Unresolved: []string{
					probedSubject,
				},
			},
			wantErr: errProbeUnresolved,
		},
		{
			name: "denied",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := verdict(tt.probe, tt.err)
			if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil) != (err == nil) {
				t.Errorf("verdict = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

type probeGauges struct {
	WriteNotDenied       uint64
	WriteProbes          uint64
	WriteProbeUnresolved uint64
	UnresolvedStreak     uint64
}

func TestARunIsRecordedUnlessItWasCanceled(t *testing.T) {
	tests := []struct {
		name  string
		probe WriteProbe
		err   error
		want  probeGauges
	}{
		{
			name: "canceled",
			err:  fmt.Errorf("wait: %w", context.Canceled),
			want: probeGauges{},
		},
		{
			name: "canceled with an open write",
			probe: WriteProbe{
				Open: []string{
					probedSubject,
				},
			},
			err: fmt.Errorf("wait: %w", context.Canceled),
			want: probeGauges{
				WriteNotDenied: 1,
			},
		},
		{
			name: "failed without unresolved targets",
			err:  errors.New("flush failed"),
			want: probeGauges{
				WriteProbes:          1,
				WriteProbeUnresolved: 1,
				UnresolvedStreak:     1,
			},
		},
		{
			name: "open beside unresolved",
			probe: WriteProbe{
				Open: []string{
					probedSubject,
				},
				Unresolved: []string{
					foreignSubject,
				},
			},
			want: probeGauges{
				WriteNotDenied:       1,
				WriteProbes:          1,
				WriteProbeUnresolved: 1,
				UnresolvedStreak:     1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			link := &Link{}

			link.record(tt.probe, tt.err)

			got := probeGauges{
				WriteNotDenied:       link.WriteNotDenied.Load(),
				WriteProbes:          link.WriteProbes.Load(),
				WriteProbeUnresolved: link.WriteProbeUnresolved.Load(),
				UnresolvedStreak:     link.UnresolvedStreak.Load(),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("gauges (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnAnswerOnAnIndexOutsideTheRunSettlesNothing(t *testing.T) {
	tests := []struct {
		name   string
		suffix string
	}{
		{
			name:   "past the last target",
			suffix: ".99",
		},
		{
			name:   "negative",
			suffix: ".-1",
		},
		{
			name:   "not a number",
			suffix: ".x",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, run := begun(t, PublishGuard(probedSubject, nil, nil))

			run.delivered(&nats.Msg{
				Subject: run.plan.inbox + tt.suffix,
			})

			want := WriteProbe{
				Unresolved: []string{
					probedSubject,
				},
			}
			probe := ended(t, run)
			if diff := cmp.Diff(want, probe); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestOnlyADeniedSubscriptionOnTheOwnInboxDeniesIt(t *testing.T) {
	tests := []struct {
		name   string
		prefix string
		err    error
		want   error
	}{
		{
			name:   "a subscription on the own inbox",
			prefix: ownInboxPrefix,
			err:    violation("Subscription", ownInboxPrefix+".abc.*"),
			want:   ErrInboxPrefixDenied,
		},
		{
			name:   "a publish into the own inbox",
			prefix: ownInboxPrefix,
			err:    violation("Publish", ownInboxPrefix+".abc.1"),
		},
		{
			name:   "a subscription on another inbox",
			prefix: ownInboxPrefix,
			err:    violation("Subscription", ownInboxPrefix+"x.abc.*"),
		},
		{
			name:   "a subscription on the own inbox under the default prefix",
			prefix: "_INBOX",
			err:    violation("Subscription", "_INBOX.abc.*"),
			want:   ErrInboxPrefixDenied,
		},
		{
			name:   "a late denial of the guard on every inbox under the default prefix",
			prefix: "_INBOX",
			err:    violation("Subscription", "_INBOX.>"),
		},
		{
			name:   "a late denial of a probe inbox guard under the default prefix",
			prefix: "_INBOX",
			err:    violation("Subscription", "_INBOX.zz-probe.3"),
		},
		{
			name:   "a late denial of the probe inbox guard below a probe inbox under the default prefix",
			prefix: "_INBOX",
			err:    violation("Subscription", "_INBOX.zz-probe.4.t"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := &Violations{
				inboxPrefix: tt.prefix,
			}

			violations.consume(tt.err)

			if diff := cmp.Diff(tt.want, violations.inboxDenial(), cmpopts.EquateErrors()); diff != "" {
				t.Errorf("inbox denied (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnInboxDenialHoldsUntilItIsForgotten(t *testing.T) {
	violations := &Violations{
		inboxPrefix: ownInboxPrefix,
	}
	violations.consume(violation("Subscription", ownInboxPrefix+".abc.*"))

	got := []error{
		violations.inboxDenial(),
		violations.inboxDenial(),
	}
	violations.forgetInboxDenial()
	got = append(got, violations.inboxDenial())

	if diff := cmp.Diff([]error{ErrInboxPrefixDenied, ErrInboxPrefixDenied, nil}, got, cmpopts.EquateErrors()); diff != "" {
		t.Errorf("inbox denied per probe (-want +got):\n%s", diff)
	}
}

func TestAnAnswerForASubscribeTargetSettlesNothing(t *testing.T) {
	_, run := begun(t, SubscribeGuard(probedSubject, probedSubject, "", probedSubject, nil))

	run.delivered(&nats.Msg{
		Subject: run.plan.inbox + ".0",
	})

	want := WriteProbe{
		Unresolved: []string{
			probedSubject,
		},
	}
	probe := ended(t, run)
	if diff := cmp.Diff(want, probe); diff != "" {
		t.Errorf("outcomes (-want +got):\n%s", diff)
	}
}

func TestOneViolationDeniesEveryTargetOnItsSubject(t *testing.T) {
	violations, run := begun(t, PublishGuard(probedSubject, nil, nil), PublishGuard(probedSubject, []byte(`{}`), nil))

	violations.consume(violation("Publish", probedSubject))

	probe := ended(t, run)
	if diff := cmp.Diff(WriteProbe{}, probe); diff != "" {
		t.Errorf("outcomes (-want +got):\n%s", diff)
	}
}

func TestACanceledWaitIsAnErrorAndAnExpiredOneIsNot(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, expire := context.WithTimeout(t.Context(), 0)
	defer expire()
	_, run := begun(t, PublishGuard(probedSubject, nil, nil))

	if err := run.wait(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("wait on a canceled context = %v, want context.Canceled", err)
	}
	if err := run.wait(expired); err != nil {
		t.Errorf("wait on an expired budget = %v, want nil", err)
	}
}

func TestTheAccountComesFromUserInfo(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		want    string
		wantErr error
	}{
		{
			name: "an account",
			data: `{"data":{"user":"x","account":"TEAM"}}`,
			want: probedAccount,
		},
		{
			name:    "no account",
			data:    `{"data":{}}`,
			wantErr: errNoAccount,
		},
		{
			name:    "an error answer",
			data:    `{"error":{"code":503,"description":"unavailable"}}`,
			wantErr: errUserInfoFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := accountOf([]byte(tt.data))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("accountOf = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("account (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnreadableUserInfoIsAnError(t *testing.T) {
	if _, err := accountOf([]byte("{")); err == nil {
		t.Errorf("accountOf on broken JSON = nil, want an error")
	}
}

func TestEveryWatchThatCannotUnsubscribeIsNamed(t *testing.T) {
	tests := []struct {
		name    string
		watches []*nats.Subscription
		want    string
	}{
		{
			name: "no watches",
		},
		{
			name: "two watches on a closed connection",
			watches: []*nats.Subscription{
				{
					Subject: probedSubject,
				},
				{
					Subject: foreignSubject,
				},
			},
			want: "unsubscribe kv.guarded: nats: connection closed\nunsubscribe kv.foreign: nats: connection closed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := unsubscribeAll(tt.watches)

			got := ""
			if err != nil {
				got = err.Error()
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("unsubscribe errors (-want +got):\n%s", diff)
			}
			if tt.want != "" && !errors.Is(err, nats.ErrConnectionClosed) {
				t.Errorf("unsubscribe errors = %v, want nats.ErrConnectionClosed", err)
			}
		})
	}
}

func TestTheUserComesFromUserInfo(t *testing.T) {
	type args struct {
		data string
	}
	type want struct {
		user string
		text string
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "a mapped certificate names its subject",
			args: args{
				data: `{"data":{"user":"CN=role,OU=ops,O=acme"}}`,
			},
			want: want{
				user: "CN=role,OU=ops,O=acme",
			},
		},
		{
			name: "an error answer is a failed user info by its code only, not an anonymous client",
			args: args{
				data: `{"error":{"code":400,"description":"Bad Request"}}`,
			},
			want: want{
				text: `$SYS.REQ.USER.INFO code 400: user info answered with an error`,
			},
			wantErr: errUserInfoFailed,
		},
		{
			name: "a body that does not decode",
			args: args{
				data: `{`,
			},
			want: want{
				text: "decode $SYS.REQ.USER.INFO: unexpected end of JSON input",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user, err := userFrom([]byte(tt.args.data))
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("userFrom = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, ErrAnonymousAdmitted) {
				t.Errorf("userFrom = %v, an anonymous client", err)
			}
			got := want{
				user: user,
			}
			if err != nil {
				got.text = err.Error()
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("userFrom (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAProbeEndsWithTheLastDenialWithoutAWait(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "every target denied",
			args: []string{
				probedSubject,
				foreignSubject,
			},
		},
		{
			name: "no targets",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				link := silentLink(t, rolePublish)
				targets := lo.Map(tt.args, func(subject string, _ int) ProbeTarget {
					return PublishGuard(subject, nil, nil)
				})
				budget, cancel := context.WithTimeout(t.Context(), ProbeBudget)
				defer cancel()
				ended := make(chan error, 1)
				started := time.Now()
				go func() {
					_, err := ProbeWriteDenied(budget, link, targets)
					ended <- err
				}()
				synctest.Wait()

				for _, subject := range tt.args {
					link.Violations.consume(violation("Publish", subject))
				}

				if err := <-ended; err != nil {
					t.Errorf("ProbeWriteDenied = %v, want every target denied", err)
				}
				difftest.Assert(t, "time from the start to the end", time.Duration(0), time.Since(started))
			})
		})
	}
}

func TestTheScopeOfACutLinkIsNotTheOneOfASingleServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		link := &Link{
			NATS:       cutFromACluster(t),
			Violations: &Violations{},
		}

		scope, err := ScopeOf(t.Context(), link)

		difftest.Assert(t, "scope", ProbeScope{}, scope)
		if !errors.Is(err, nats.ErrReconnectBufExceeded) {
			t.Fatalf("ScopeOf = %v, want %v", err, nats.ErrReconnectBufExceeded)
		}
	})
}
