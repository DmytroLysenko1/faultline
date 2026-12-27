package main

import (
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
)

const (
	eventAuthNotRequired    = "nats.auth_not_required"
	reasonAnonymousAdmitted = "anonymous_admitted"
	reasonPlaintextAllowed  = "plaintext_allowed"
)

const (
	provisionerClient = provisionerInstance + instanceSuffix + linkSeparator + rightstest.ControlLink
	tokensClient      = rights.TokensName + instanceSuffix + linkSeparator + rightstest.ControlLink
	tokenProbeSubject = "$KV.ingest_tokens.zz-probe"
	tokenMsgDelete    = "$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens"
	isolatedTokenAPI  = "$JS.TOKENS.>"
	isolatedTokenRead = "$JS.TOKENS.STREAM.MSG.GET.KV_ingest_tokens"
	inspectorUser     = "inspector"
	inspectorPassword = "inspector-pw"
	streamCreateProbe = natsjstest.StreamAPIPrefix + "CREATE.zz-probe"
	oneReport         = 1
)

type commandServer struct {
	url     string
	inspect string
	values  map[string]string
}

type commandOutcome struct {
	Code    int
	Reports int
}

type natsCommand struct {
	name string
	user string
	run  func(t *testing.T, values map[string]string) commandOutcome
}

func natsCommands() []natsCommand {
	return []natsCommand{
		{
			name: "provision",
			user: rights.ProvisionerName,
			run:  provisionReported(eventAuthNotRequired),
		},
		{
			name: "tokens init",
			user: rights.TokensName,
			run:  tokensReported(actionInit),
		},
		{
			name: "tokens issue",
			user: rights.TokensName,
			run:  tokensReported(actionIssue, "--stdout"),
		},
	}
}

func provisionReported(event string) func(*testing.T, map[string]string) commandOutcome {
	return func(t *testing.T, values map[string]string) commandOutcome {
		t.Helper()
		return provisionReport(t, values, event)
	}
}

func provisionReport(t *testing.T, values map[string]string, event string) commandOutcome {
	t.Helper()
	logs := &logtest.Buffer{}
	code := provisionCommand(&process{
		Notify:    signaltest.NewNotify().Context,
		Args:      []string{provisionArg},
		Lookup:    environment(values),
		ReadBuild: noBuildRecord,
		Stderr:    logs,
		Hostname:  podHostname,
	})
	return commandOutcome{
		Code:    code,
		Reports: len(logs.All(t, event)),
	}
}

func tokensReported(args ...string) func(*testing.T, map[string]string) commandOutcome {
	return func(t *testing.T, values map[string]string) commandOutcome {
		t.Helper()
		run := tokensWith(t, values, filetest.Open(t), args...)
		return commandOutcome{
			Code:    run.Code,
			Reports: failureReports(run.Stderr),
		}
	}
}

func anonymousServer(configure ...func(*server.Options)) func(*testing.T, string) commandServer {
	return func(t *testing.T, user string) commandServer {
		t.Helper()
		url := natsjstest.Start(t, singleNATSNode, configure...).URLs()[0]
		return commandServer{
			url:     url,
			inspect: url,
			values:  credsValues(t, url, user, nil),
		}
	}
}

func noAuthAs(user string) func(*server.Options) {
	return func(options *server.Options) {
		rightstest.AppAsNoAuth(options)
		options.Users[0].Permissions = rightstest.Permissions(user)
	}
}

func withInspectorUser(options *server.Options) {
	options.Users = append(options.Users, &server.User{
		Username: inspectorUser,
		Password: inspectorPassword,
	})
}

func usersWithNoAuth(t *testing.T, user string) commandServer {
	t.Helper()
	started := anonymousServer(noAuthAs(user), withInspectorUser)(t, user)
	started.inspect = strings.Replace(started.url, "://", "://"+inspectorUser+":"+inspectorPassword+"@", 1)
	return started
}

func plaintextServer(t *testing.T, user string) commandServer {
	t.Helper()
	mapped := newMappedNATS(t)
	cluster := natsjstest.Start(t, singleNATSNode,
		natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, clientVerified), noAuthAs(user), rightstest.PlaintextAllowed)
	url := localhostURLOf(t, cluster.URLs()[0])
	return commandServer{
		url:    url,
		values: mapped.values(t, credsValues(t, url, user, nil), user, mapped.Client(t, user)),
	}
}

func TestEveryNATSCommandRefusesAServerThatAdmitsAnonymous(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T, user string) commandServer
		want commandOutcome
	}{
		{
			name: "a server without auth",
			args: anonymousServer(),
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
		{
			name: "users with a no_auth_user",
			args: usersWithNoAuth,
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
		{
			name: "a system account only",
			args: anonymousServer(rightstest.SystemAccountOnly),
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
		{
			name: "a verified TLS server that allows plaintext",
			args: plaintextServer,
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
	}
	for _, tt := range tests {
		for _, command := range natsCommands() {
			t.Run(tt.name+" "+command.name, func(t *testing.T) {
				started := tt.args(t, command.user)

				got := command.run(t, started.values)

				difftest.Assert(t, "outcome", tt.want, got)
			})
		}
	}
}

func TestEveryNATSCommandRefusesWritesItsRightsShouldDeny(t *testing.T) {
	type args struct {
		rightsOf func(string) (natsjstest.Rights, bool)
		user     string
		env      map[string]string
		command  func(*testing.T, map[string]string) commandOutcome
	}
	tests := []struct {
		name string
		args args
		want commandOutcome
	}{
		{
			name: "provision with the token keys open",
			args: args{
				rightsOf: rightstest.OpenedRights(rightstest.OpenByClient{
					provisionerClient: {tokenProbeSubject},
				}),
				user:    rights.ProvisionerName,
				command: provisionReported(selfalert.NATSWriteNotDenied),
			},
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
		{
			name: "provision reading the isolated token API",
			args: args{
				rightsOf: subscribing(provisionerClient, isolatedTokenRead),
				user:     rights.ProvisionerName,
				command:  provisionReported(selfalert.NATSWriteNotDenied),
			},
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
		{
			name: "tokens list with message delete open",
			args: args{
				rightsOf: rightstest.OpenedRights(rightstest.OpenByClient{
					tokensClient: {tokenMsgDelete},
				}),
				user:    rights.TokensName,
				command: tokensReported(actionList),
			},
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
		{
			name: "tokens list with an inbox outside the sub.allow",
			args: args{
				rightsOf: subscribingOnly(tokensClient, natsjs.RoleInboxPrefix(rights.TokensName)+".>"),
				user:     rights.TokensName,
				env: map[string]string{
					envNATSInboxPrefix: natsjs.RoleInboxPrefix(rights.ProcessorName),
				},
				command: tokensReported(actionList),
			},
			want: commandOutcome{
				Code:    exitConfig,
				Reports: oneReport,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := natsjstest.Start(t, singleNATSNode, natsjstest.WithAuth(natsjstest.NamedAuth{
				RightsOf: tt.args.rightsOf,
			})).URLs()[0]

			values := credsValues(t, url, tt.args.user, nil)
			maps.Copy(values, tt.args.env)

			got := tt.args.command(t, values)

			difftest.Assert(t, "outcome", tt.want, got)
		})
	}
}

func subscribing(clientName, subject string) func(string) (natsjstest.Rights, bool) {
	return func(name string) (natsjstest.Rights, bool) {
		granted, known := rightsByClientName(name)
		if name != clientName {
			return granted, known
		}
		granted.SubscribeAllow = append(granted.SubscribeAllow, subject)
		granted.SubscribeDeny = lo.Without(granted.SubscribeDeny, isolatedTokenAPI)
		return granted, known
	}
}

func subscribingOnly(clientName, subject string) func(string) (natsjstest.Rights, bool) {
	return func(name string) (natsjstest.Rights, bool) {
		granted, known := rightsByClientName(name)
		if name != clientName {
			return granted, known
		}
		granted.SubscribeAllow = []string{subject}
		return granted, known
	}
}

func silencedCertUser(t *testing.T, user string) map[string]string {
	t.Helper()
	mapped := newMappedNATS(t)
	tokens := natsjstest.MappedUsers(rightstest.MappedUser(rights.TokensName))
	denied := natsjstest.PublishDeniedFor(user, natsjs.UserInfoSubject)
	url := mapped.Start(t, clientVerified, rightstest.MappedRoles, tokens, denied)
	return mapped.values(t, credsValues(t, url, user, nil), user, mapped.Client(t, user))
}

func TestAnUnansweredCreateProbeEndsTheProvisionWithExitOne(t *testing.T) {
	proxy := natsjstest.StartProxy(t, startNATS(t, singleNATSNode).URLs()[0])
	proxy.Silence(streamCreateProbe)

	got := provisionReport(t, credsValues(t, proxy.URL(), rights.ProvisionerName, nil), rolestacktest.EventWriteProbeUnresolved)

	difftest.Assert(t, "outcome", commandOutcome{
		Code:    exitFailure,
		Reports: oneReport,
	}, got)
}

func TestAStoppedTokensCommandExitsWithOne(t *testing.T) {
	type args struct {
		values func(t *testing.T, stop context.CancelFunc) map[string]string
		stopOn string
	}
	tests := []struct {
		name string
		args args
		want commandOutcome
	}{
		{
			name: "before it connects",
			args: args{
				values: func(t *testing.T, stop context.CancelFunc) map[string]string {
					stop()
					return credsValues(t, startNATS(t, singleNATSNode).URLs()[0], rights.TokensName, nil)
				},
			},
			want: commandOutcome{
				Code:    exitFailure,
				Reports: oneReport,
			},
		},
		{
			name: "during the auth proof",
			args: args{
				values: func(t *testing.T, _ context.CancelFunc) map[string]string {
					return silencedCertUser(t, rights.TokensName)
				},
				stopOn: natsjs.UserInfoSubject,
			},
			want: commandOutcome{
				Code:    exitFailure,
				Reports: oneReport,
			},
		},
		{
			name: "during the deny probe",
			args: args{
				values: stoppedOnTheFirstSilencedProbe,
			},
			want: commandOutcome{
				Code:    exitFailure,
				Reports: oneReport,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := stoppedTokens(t, tt.args.values, tt.args.stopOn)

			difftest.Assert(t, "outcome", tt.want, got)
		})
	}
}

func stoppedOnTheFirstSilencedProbe(t *testing.T, stop context.CancelFunc) map[string]string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, startNATS(t, singleNATSNode).URLs()[0])
	proxy.SilenceWhere(natsjstest.Prefixed(natsjstest.StreamAPIPrefix), stop)
	return credsValues(t, proxy.URL(), rights.TokensName, nil)
}

func stoppedTokens(t *testing.T, values func(*testing.T, context.CancelFunc) map[string]string, stopOn string) commandOutcome {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stderr := &logtest.Buffer{
		StopOn: logtest.Marker{
			Text: stopOn,
			Stop: cancel,
		},
	}
	current := processOf(values(t, cancel))
	current.Args = []string{commandTokens, actionList}
	current.Stderr = stderr
	admin, request, err := parseTokens(current, clock.System{})
	if err != nil {
		t.Fatalf("parseTokens: %v", err)
	}

	exit := runTokens(ctx, current, admin, &request)

	return commandOutcome{
		Code:    exit,
		Reports: failureReports(stderr.String()),
	}
}

func failureReports(stderr string) int {
	return len(lo.Filter(strings.Split(stderr, "\n"), func(line string, _ int) bool {
		return strings.HasPrefix(line, failurePrefix)
	}))
}
