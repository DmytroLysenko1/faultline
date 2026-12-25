package natsjs_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
)

const (
	watchedAll     = "watched.>"
	watchedOne     = "watched.one"
	watchedOther   = "watched.other"
	triggerOne     = "trigger.one"
	jsAPIInfo      = "$JS.API.INFO"
	ownInbox       = "_INBOX.me"
	ownInboxAll    = "_INBOX.me.>"
	otherInboxAll  = "_INBOX.other.>"
	inboxAll       = "_INBOX.>"
	errorOpen      = "a probe is open"
	errorNone      = "none"
	errorUndecided = "undecided"
	errorInbox     = "inbox denied"
	everySubject   = ">"
	probeInboxTwo  = "_INBOX.zz-probe.3"
	probeInboxMore = "_INBOX.zz-probe.4.t"
)

const reconnectBudget = 30 * time.Second

type subscribeArgs struct {
	nodes          int
	publishDeny    []string
	subscribeAllow []string
	subscribeDeny  []string
	inboxPrefix    string
	budget         time.Duration
	targets        []natsjs.ProbeTarget
}

func startSubscriber(t *testing.T, args *subscribeArgs) *natsjs.Link {
	t.Helper()
	cluster := natsjstest.Start(t, max(args.nodes, singleNode), func(options *server.Options) {
		options.Users = []*server.User{
			{
				Username: proberUser,
				Password: proberPassword,
				Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{
						Deny: args.publishDeny,
					},
					Subscribe: &server.SubjectPermission{
						Allow: args.subscribeAllow,
						Deny:  args.subscribeDeny,
					},
				},
			},
		}
	})
	options := optionsFor(t, userURLs(cluster, proberUser, proberPassword))
	options.InboxPrefix = args.inboxPrefix
	return natsunittest.DialSettings(t, natsjs.UnvalidatedSettings(*options)).Publish
}

func errorKind(err error) string {
	if err == nil {
		return errorNone
	}
	if errors.Is(err, natsjs.ErrWriteNotDenied) {
		return errorOpen
	}
	if errors.Is(err, natsjs.ErrInboxPrefixDenied) {
		return errorInbox
	}
	return errorUndecided
}

func TestEachReadAndControlTargetEndsInOneOutcome(t *testing.T) {
	tests := []struct {
		name    string
		args    subscribeArgs
		want    natsjs.WriteProbe
		wantErr string
	}{
		{
			name: "a denied subscription",
			args: subscribeArgs{
				budget:        natsjstest.SettleWithin,
				subscribeDeny: []string{watchedAll},
				targets: []natsjs.ProbeTarget{
					natsjs.SubscribeGuard(watchedAll, watchedOne, "", watchedOne, nil),
				},
			},
			wantErr: errorNone,
		},
		{
			name: "an open subscription",
			args: subscribeArgs{
				budget: natsjstest.SettleWithin,
				targets: []natsjs.ProbeTarget{
					natsjs.SubscribeGuard(watchedAll, watchedOne, "", watchedOne, nil),
				},
			},
			want: natsjs.WriteProbe{
				Open: []string{watchedAll},
			},
			wantErr: errorOpen,
		},
		{
			name: "a denied trigger",
			args: subscribeArgs{
				budget:      natsjstest.SettleWithin,
				publishDeny: []string{triggerOne},
				targets: []natsjs.ProbeTarget{
					natsjs.SubscribeGuard(watchedAll, triggerOne, "", watchedOne, nil),
				},
			},
			want: natsjs.WriteProbe{
				Unresolved: []string{watchedAll},
			},
			wantErr: errorUndecided,
		},
		{
			name: "a delivery on another subject",
			args: subscribeArgs{
				budget: silentBudget,
				targets: []natsjs.ProbeTarget{
					natsjs.SubscribeGuard(watchedAll, watchedOther, "", watchedOne, nil),
				},
			},
			want: natsjs.WriteProbe{
				Unresolved: []string{watchedAll},
			},
			wantErr: errorUndecided,
		},
		{
			name: "an answered control",
			args: subscribeArgs{
				budget: natsjstest.SettleWithin,
				targets: []natsjs.ProbeTarget{
					natsjs.ControlGuard(jsAPIInfo, nil),
				},
			},
			wantErr: errorNone,
		},
		{
			name: "a denied control",
			args: subscribeArgs{
				budget:      natsjstest.SettleWithin,
				publishDeny: []string{jsAPIInfo},
				targets: []natsjs.ProbeTarget{
					natsjs.ControlGuard(jsAPIInfo, nil),
				},
			},
			want: natsjs.WriteProbe{
				Unresolved: []string{jsAPIInfo},
			},
			wantErr: errorUndecided,
		},
		{
			name: "a denied publish into the own inbox",
			args: subscribeArgs{
				budget:      natsjstest.SettleWithin,
				publishDeny: []string{inboxAll},
				targets: []natsjs.ProbeTarget{
					natsjs.InboxGuard(),
				},
			},
			wantErr: errorNone,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			link := startSubscriber(t, &tt.args)
			ctx, cancel := context.WithTimeout(t.Context(), tt.args.budget)
			defer cancel()

			probe, err := natsjs.ProbeWriteDenied(ctx, link, tt.args.targets)

			if got := errorKind(err); got != tt.wantErr {
				t.Errorf("err = %v (%s), want %s", err, got, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, probe); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnInboxPrefixOutsideTheSubscribeAllowIsNamed(t *testing.T) {
	tests := []struct {
		name    string
		args    subscribeArgs
		wantErr error
	}{
		{
			name: "the own prefix is allowed",
			args: subscribeArgs{
				subscribeAllow: []string{ownInboxAll},
				inboxPrefix:    ownInbox,
			},
		},
		{
			name: "only another prefix is allowed",
			args: subscribeArgs{
				subscribeAllow: []string{otherInboxAll},
				inboxPrefix:    ownInbox,
			},
			wantErr: natsjs.ErrInboxPrefixDenied,
		},
		{
			name: "the default prefix is not allowed",
			args: subscribeArgs{
				subscribeAllow: []string{otherInboxAll},
			},
			wantErr: natsjs.ErrInboxPrefixDenied,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.args.targets = []natsjs.ProbeTarget{
				natsjs.ControlGuard(jsAPIInfo, nil),
			}
			link := startSubscriber(t, &tt.args)
			ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
			defer cancel()

			_, err := natsjs.ProbeWriteDenied(ctx, link, tt.args.targets)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("ProbeWriteDenied = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

type linkStep func(ctx context.Context, link *natsjs.Link) error

func scopeStep(ctx context.Context, link *natsjs.Link) error {
	_, err := natsjs.ScopeOf(ctx, link)
	return err
}

func probeStep(ctx context.Context, link *natsjs.Link) error {
	_, err := natsjs.ProbeWriteDenied(ctx, link, []natsjs.ProbeTarget{natsjs.ControlGuard(jsAPIInfo, nil)})
	return err
}

func runSteps(t *testing.T, link *natsjs.Link, steps []linkStep) []string {
	t.Helper()
	kinds := make([]string, 0, len(steps))
	for _, step := range steps {
		ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
		kinds = append(kinds, errorKind(step(ctx, link)))
		cancel()
	}
	return kinds
}

func TestADeniedInboxPrefixIsNamedOnEveryRunOfTheConnection(t *testing.T) {
	type args struct {
		nodes int
		steps []linkStep
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "a single node probes twice",
			args: args{
				nodes: singleNode,
				steps: []linkStep{
					probeStep,
					probeStep,
				},
			},
			want: []string{
				errorInbox,
				errorInbox,
			},
		},
		{
			name: "a cluster reads its scope, probes and reads it again",
			args: args{
				nodes: threeNodes,
				steps: []linkStep{
					scopeStep,
					scopeStep,
					probeStep,
					scopeStep,
				},
			},
			want: []string{
				errorInbox,
				errorInbox,
				errorInbox,
				errorInbox,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			link := startSubscriber(t, &subscribeArgs{
				nodes:          tt.args.nodes,
				subscribeAllow: []string{otherInboxAll},
				inboxPrefix:    ownInbox,
			})

			got := runSteps(t, link, tt.args.steps)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("errors per run (-want +got):\n%s", diff)
			}
		})
	}
}

func awaitReconnect(t *testing.T, reprobe <-chan *natsjs.Link, link *natsjs.Link) {
	t.Helper()
	deadline := time.After(reconnectBudget)
	for {
		select {
		case reconnected := <-reprobe:
			if reconnected == link {
				return
			}
		case <-deadline:
			t.Fatalf("no reconnect within %v", reconnectBudget)
		}
	}
}

func TestAReconnectWithCredsThatStillDenyTheInboxPrefixKeepsTheDenial(t *testing.T) {
	cluster := natsjstest.Start(t, threeNodes, func(options *server.Options) {
		options.Users = []*server.User{
			{
				Username: proberUser,
				Password: proberPassword,
				Permissions: &server.Permissions{
					Subscribe: &server.SubjectPermission{
						Allow: []string{otherInboxAll},
					},
				},
			},
		}
	})
	reprobe := make(chan *natsjs.Link, reprobeRoom)
	options := optionsFor(t, userURLs(cluster, proberUser, proberPassword))
	options.InboxPrefix = ownInbox
	link := natsunittest.DialSettings(t, natsjs.UnvalidatedSettings(*options).WithReprobe(reprobe)).Publish
	before := runSteps(t, link, []linkStep{probeStep})

	if err := link.NATS.ForceReconnect(); err != nil {
		t.Fatalf("ForceReconnect: %v", err)
	}
	awaitReconnect(t, reprobe, link)
	after := runSteps(t, link, []linkStep{
		scopeStep,
		probeStep,
	})

	want := []string{
		errorInbox,
		errorInbox,
		errorInbox,
	}
	if diff := cmp.Diff(want, append(before, after...)); diff != "" {
		t.Errorf("errors before and after the reconnect (-want +got):\n%s", diff)
	}
}

func TestAReconnectWithAnAllowedInboxPrefixClearsTheDenial(t *testing.T) {
	var settings *server.Options
	cluster := natsjstest.Start(t, singleNode, func(options *server.Options) {
		options.Users = []*server.User{
			{
				Username: proberUser,
				Password: proberPassword,
				Permissions: &server.Permissions{
					Subscribe: &server.SubjectPermission{
						Allow: []string{otherInboxAll},
					},
				},
			},
		}
		settings = options
	})
	reprobe := make(chan *natsjs.Link, reprobeRoom)
	options := optionsFor(t, userURLs(cluster, proberUser, proberPassword))
	options.InboxPrefix = ownInbox
	link := natsunittest.DialSettings(t, natsjs.UnvalidatedSettings(*options).WithReprobe(reprobe)).Publish
	denied := runSteps(t, link, []linkStep{probeStep})

	settings.Port = cluster.Servers[0].Addr().(*net.TCPAddr).Port
	settings.Users[0].Permissions.Subscribe.Allow = []string{ownInboxAll}
	cluster.Stop(0)
	cluster.Restart(0)
	awaitReconnect(t, reprobe, link)
	ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
	defer cancel()
	probe, err := natsjs.ProbeWriteDenied(ctx, link, []natsjs.ProbeTarget{natsjs.ControlGuard(jsAPIInfo, nil)})

	if diff := cmp.Diff([]string{errorInbox}, denied); diff != "" {
		t.Errorf("before the reconnect (-want +got):\n%s", diff)
	}
	if err != nil {
		t.Errorf("ProbeWriteDenied after the reconnect = %v, want nil", err)
	}
	if diff := cmp.Diff(natsjs.WriteProbe{}, probe); diff != "" {
		t.Errorf("outcomes after the reconnect (-want +got):\n%s", diff)
	}
}

func TestAWildcardInboxAllowIsCaught(t *testing.T) {
	inboxDeny := []string{natsjs.InboxDeny}
	tests := []struct {
		name    string
		args    subscribeArgs
		want    natsjs.WriteProbe
		wantErr string
	}{
		{
			name: "any role inbox",
			args: subscribeArgs{
				publishDeny:    inboxDeny,
				subscribeAllow: []string{"_INBOX.*.>"},
			},
			want: natsjs.WriteProbe{
				Open: []string{
					probeInboxTwo,
					probeInboxMore,
				},
			},
			wantErr: errorOpen,
		},
		{
			name: "any inbox two tokens deep",
			args: subscribeArgs{
				publishDeny:    inboxDeny,
				subscribeAllow: []string{"_INBOX.*.*.>"},
			},
			want: natsjs.WriteProbe{
				Open: []string{probeInboxMore},
			},
			wantErr: errorOpen,
		},
		{
			name: "any inbox of exactly three tokens",
			args: subscribeArgs{
				publishDeny:    inboxDeny,
				subscribeAllow: []string{"_INBOX.*.*.*"},
			},
			want: natsjs.WriteProbe{
				Open: []string{probeInboxMore},
			},
			wantErr: errorOpen,
		},
		{
			name: "any inbox of exactly two tokens",
			args: subscribeArgs{
				publishDeny:    inboxDeny,
				subscribeAllow: []string{"_INBOX.*.*"},
			},
			wantErr: errorInbox,
		},
		{
			name: "every inbox",
			args: subscribeArgs{
				publishDeny:    inboxDeny,
				subscribeAllow: []string{inboxAll},
			},
			want: natsjs.WriteProbe{
				Open: []string{
					inboxAll,
					probeInboxTwo,
					probeInboxMore,
				},
			},
			wantErr: errorOpen,
		},
		{
			name: "no subscribe allow",
			args: subscribeArgs{
				publishDeny: inboxDeny,
			},
			want: natsjs.WriteProbe{
				Open: []string{
					everySubject,
					inboxAll,
					probeInboxTwo,
					probeInboxMore,
				},
			},
			wantErr: errorOpen,
		},
		{
			name: "a role that may publish into its own inbox",
			args: subscribeArgs{
				subscribeAllow: []string{ownInboxAll},
			},
			want: natsjs.WriteProbe{
				Open: []string{ownInbox},
			},
			wantErr: errorOpen,
		},
		{
			name: "only the own role inbox",
			args: subscribeArgs{
				publishDeny:    inboxDeny,
				subscribeAllow: []string{ownInboxAll},
			},
			wantErr: errorNone,
		},
		{
			name: "an undelivered control",
			args: subscribeArgs{
				publishDeny:    []string{jsAPIInfo, natsjs.InboxDeny},
				subscribeAllow: []string{ownInboxAll},
			},
			want: natsjs.WriteProbe{
				Unresolved: []string{
					jsAPIInfo,
					inboxAll,
					probeInboxTwo,
					probeInboxMore,
				},
			},
			wantErr: errorUndecided,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.args.subscribeDeny = natsjs.RoleSubDeny()
			tt.args.inboxPrefix = ownInbox
			link := startSubscriber(t, &tt.args)
			ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
			defer cancel()

			probe, err := natsjs.ProbeWriteDenied(ctx, link, natsjs.InboxGuards(natsjs.ProbeScope{}))

			if got := errorKind(err); got != tt.wantErr {
				t.Errorf("err = %v (%s), want %s", err, got, tt.wantErr)
			}
			if tt.wantErr == errorInbox {
				return
			}
			if diff := cmp.Diff(tt.want, probe, cmpopts.AcyclicTransformer("ownInbox", ownInboxOf)); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

func ownInboxOf(subject string) string {
	if strings.HasPrefix(subject, ownInbox+".") {
		return ownInbox
	}
	return subject
}
