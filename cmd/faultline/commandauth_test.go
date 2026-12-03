package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	tokensDN           = "CN=tokens"
	controlLink        = "control"
	provisionerClient  = provisionerInstance + instanceSuffix + linkSeparator + controlLink
	tokensClient       = rights.TokensName + instanceSuffix + linkSeparator + controlLink
	tokenProbeSubject  = "$KV.ingest_tokens.zz-probe"
	tokenMsgDelete     = "$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens"
	eventTimedOut      = "provision.timed_out"
	anonymousAdmitted  = "the NATS server admits a client without this identity"
	plaintextAccepted  = "the NATS server accepts plaintext clients"
	writeNotDeniedText = "write to a guarded stream is not denied"
	authProofPrefix    = "prove NATS auth: "
	atPlaceholder      = "<at>"
	isolatedTokenAPI   = "$JS.TOKENS.>"
	isolatedTokenRead  = "$JS.TOKENS.STREAM.MSG.GET.KV_ingest_tokens"
	inspectorUser      = "inspector"
	inspectorPassword  = "inspector-pw"
	streamCreateProbe  = "$JS.API.STREAM.CREATE.zz-probe"

	authProbeUnresolvedHint = "every configured NATS URL must answer a dial without identity and the user needs publish " +
		"on $SYS.REQ.USER.INFO; a restart repeats the proof"
)

type commandServer struct {
	url     string
	inspect string
	values  map[string]string
}

type commandOutcome struct {
	Code    int
	Report  string
	Streams []string
}

type natsCommand struct {
	name string
	user string
	run  func(t *testing.T, values map[string]string) commandOutcome
	want func(refusal authRefusal, text string) string
}

func natsCommands() []natsCommand {
	return []natsCommand{
		{
			name: "provision",
			user: rights.ProvisionerName,
			run:  provisionReported(eventAuthNotRequired, "reason", "hint"),
			want: provisionRefusal,
		},
		{
			name: "tokens init",
			user: rights.TokensName,
			run:  tokensReported(actionInit),
			want: tokensRefusal,
		},
		{
			name: "tokens issue",
			user: rights.TokensName,
			run:  tokensReported(actionIssue, "--stdout"),
			want: tokensRefusal,
		},
	}
}

func provisionRefusal(refusal authRefusal, _ string) string {
	return "ERROR " + refusal.reason + " " + refusal.hint + "\n"
}

func tokensRefusal(refusal authRefusal, text string) string {
	return failurePrefix + authProofPrefix + atPlaceholder + ": " + text + "\n" + refusal.hint + "\n"
}

func withoutAt(report string) string {
	head, rest, proved := strings.Cut(report, authProofPrefix)
	if !proved {
		return report
	}
	_, tail, _ := strings.Cut(rest, ": ")
	return head + authProofPrefix + atPlaceholder + ": " + tail
}

func provisionReported(event string, keys ...string) func(*testing.T, map[string]string) commandOutcome {
	return func(t *testing.T, values map[string]string) commandOutcome {
		t.Helper()
		return provisionWithBudget(t, values, provisionBudget, event, keys...)
	}
}

func provisionWithBudget(
	t *testing.T,
	values map[string]string,
	budget time.Duration,
	event string,
	keys ...string,
) commandOutcome {
	t.Helper()
	logs := &logBuffer{}
	code := provisionWithin(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(values),
		Stderr:   logs,
		Hostname: podHostname,
	}, budget)
	return commandOutcome{
		Code:   code,
		Report: eventReport(t, logs, event, keys...),
	}
}

func eventReport(t *testing.T, logs *logBuffer, event string, keys ...string) string {
	t.Helper()
	var report strings.Builder
	for _, line := range logs.all(t, event) {
		fields := []string{fmt.Sprint(line["level"])}
		for _, key := range keys {
			fields = append(fields, fmt.Sprint(line[key]))
		}
		report.WriteString(strings.Join(fields, " ") + "\n")
	}
	return report.String()
}

func tokensReported(args ...string) func(*testing.T, map[string]string) commandOutcome {
	return func(t *testing.T, values map[string]string) commandOutcome {
		t.Helper()
		run := tokensWith(t, values, capturedStdout(t), args...)
		return commandOutcome{
			Code:   run.Code,
			Report: withoutAt(failureLines(run.Stderr)),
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
		appAsNoAuth(options)
		options.Users[0].Permissions = roleRights(user)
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
		natsjstest.ServeTLS(t, mapped.authority, mapped.server, clientVerified), noAuthAs(user), plaintextAllowed)
	url := localhostURLOf(t, cluster.URLs()[0])
	return commandServer{
		url:    url,
		values: mapped.values(t, credsValues(t, url, user, nil), user, issueClient(t, mapped.authority, user)),
	}
}

func TestEveryNATSCommandRefusesAServerThatAdmitsAnonymous(t *testing.T) {
	type args struct {
		start func(t *testing.T, user string) commandServer
	}
	type want struct {
		refusal authRefusal
		text    string
	}
	anonymous := authRefusal{
		reason: reasonAnonymousAdmitted,
		hint:   hintAnonymousAdmitted,
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a server without auth",
			args: args{
				start: anonymousServer(),
			},
			want: want{
				refusal: anonymous,
				text:    anonymousAdmitted,
			},
		},
		{
			name: "users with a no_auth_user",
			args: args{
				start: usersWithNoAuth,
			},
			want: want{
				refusal: anonymous,
				text:    anonymousAdmitted,
			},
		},
		{
			name: "a system account only",
			args: args{
				start: anonymousServer(systemAccountOnly),
			},
			want: want{
				refusal: anonymous,
				text:    anonymousAdmitted,
			},
		},
		{
			name: "a verified TLS server that allows plaintext",
			args: args{
				start: plaintextServer,
			},
			want: want{
				refusal: authRefusal{
					reason: reasonPlaintextAllowed,
					hint:   hintPlaintextAllowed,
				},
				text: plaintextAccepted,
			},
		},
	}
	for _, tt := range tests {
		for _, command := range natsCommands() {
			t.Run(tt.name+" "+command.name, func(t *testing.T) {
				started := tt.args.start(t, command.user)

				got := command.run(t, started.values)
				got.Streams = streamNames(t, started.inspect)

				assertDiff(t, "outcome", commandOutcome{
					Code:   exitConfig,
					Report: command.want(tt.want.refusal, tt.want.text),
				}, got)
			})
		}
	}
}

func TestATokensRefusalNamesWhereItWasProved(t *testing.T) {
	tests := []struct {
		name string
		args func(*testing.T, string) commandServer
		want commandOutcome
	}{
		{
			name: "a server without auth",
			args: anonymousServer(),
			want: commandOutcome{
				Code:   exitConfig,
				Report: failurePrefix + authProofPrefix + "publish: " + anonymousAdmitted + "\n" + hintAnonymousAdmitted + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			started := tt.args(t, rights.TokensName)
			run := tokensWith(t, started.values, capturedStdout(t), actionList)

			got := commandOutcome{
				Code:   run.Code,
				Report: failureLines(run.Stderr),
			}

			assertDiff(t, "outcome", tt.want, got)
		})
	}
}

func streamNames(t *testing.T, url string) []string {
	t.Helper()
	var names []string
	if url == "" {
		return names
	}
	listed := natsjstest.JetStream(t, url).StreamNames(t.Context())
	for name := range listed.Name() {
		names = append(names, name)
	}
	return names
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
				rightsOf: openedRights(openByClient{
					provisionerClient: {tokenProbeSubject},
				}),
				user:    rights.ProvisionerName,
				command: provisionReported(notDeniedEvent, "link", "open", "error"),
			},
			want: commandOutcome{
				Code: exitConfig,
				Report: "ERROR control [" + tokenProbeSubject + "] link control: probe writes, open [" +
					tokenProbeSubject + "]: " + writeNotDeniedText + "\n",
			},
		},
		{
			name: "provision reading the isolated token API",
			args: args{
				rightsOf: subscribing(provisionerClient, isolatedTokenRead),
				user:     rights.ProvisionerName,
				command:  provisionReported(notDeniedEvent, "error"),
			},
			want: commandOutcome{
				Code: exitConfig,
				Report: "ERROR link control: probe writes, open [" + isolatedTokenRead + "]: " +
					writeNotDeniedText + "\n",
			},
		},
		{
			name: "tokens list with message delete open",
			args: args{
				rightsOf: openedRights(openByClient{
					tokensClient: {tokenMsgDelete},
				}),
				user:    rights.TokensName,
				command: tokensReported(actionList),
			},
			want: commandOutcome{
				Code: exitConfig,
				Report: failurePrefix + "link control: probe writes, open [" + tokenMsgDelete + "]: " +
					writeNotDeniedText + "\n" + hintWriteNotDenied + "\n",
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
				Code: exitConfig,
				Report: failurePrefix + "link control: probe writes: " + natsjs.ErrInboxPrefixDenied.Error() + "\n" +
					hintInboxPrefixDenied + "\n",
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
			got.Streams = streamNames(t, url)

			assertDiff(t, "outcome", tt.want, got)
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

func silencedTokenKeys(t *testing.T, url string) string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, url)
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, tokenKeyPrefix) {
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
	return proxy.URL()
}

func userInfoDeniedFor(dn string) func(*server.Options) {
	return func(options *server.Options) {
		at := slices.IndexFunc(options.Users, func(user *server.User) bool {
			return user.Username == dn
		})
		publish := options.Users[at].Permissions.Publish
		publish.Deny = slices.Concat(publish.Deny, []string{userInfoRequest})
	}
}

func mappedTokens(options *server.Options) {
	options.Users = append(options.Users, &server.User{
		Username:    tokensDN,
		Permissions: roleRights(rights.TokensName),
	})
}

func silencedCertUser(t *testing.T, user, dn string) map[string]string {
	t.Helper()
	mapped := newMappedNATS(t)
	url := mapped.start(t, clientVerified, mappedUsers, mappedTokens, userInfoDeniedFor(dn))
	return mapped.values(t, credsValues(t, url, user, nil), user, issueClient(t, mapped.authority, user))
}

func TestAProvisionOverItsBudgetReportsTheTimeoutNotTheProbe(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T) map[string]string
		want commandOutcome
	}{
		{
			name: "during the auth proof",
			args: func(t *testing.T) map[string]string {
				return silencedCertUser(t, rights.ProvisionerName, provisionerDN)
			},
			want: commandOutcome{
				Code: exitFailure,
				Report: "ERROR " + errProvisionTimedOut.Error() + ": " + authProofPrefix +
					context.DeadlineExceeded.Error() + "\n",
			},
		},
		{
			name: "during the deny probe",
			args: func(t *testing.T) map[string]string {
				url := silencedTokenKeys(t, startNATS(t, singleNATSNode).URLs()[0])
				return credsValues(t, url, rights.ProvisionerName, nil)
			},
			want: commandOutcome{
				Code: exitFailure,
				Report: "ERROR " + errProvisionTimedOut.Error() + ": probe writes: " +
					context.DeadlineExceeded.Error() + "\n",
			},
		},
		{
			name: "during the create probe",
			args: silencedCreateProbe,
			want: commandOutcome{
				Code: exitFailure,
				Report: "ERROR " + errProvisionTimedOut.Error() + ": probe stream creation: " +
					context.DeadlineExceeded.Error() + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := provisionWithBudget(t, tt.args(t), natsjs.ProbeBudget/2, eventTimedOut, "error")

			assertDiff(t, "outcome", tt.want, got)
		})
	}
}

func TestAnUnansweredCreateProbeEndsTheProvisionWithItsHint(t *testing.T) {
	want := commandOutcome{
		Code: exitFailure,
		Report: "ERROR control link control: probe stream creation, unresolved [" + streamCreateProbe + "]: " +
			"write probe unresolved NATS did not answer the write probe on this link within " +
			natsjs.ProbeBudget.String() + silentProbeHint + "\n",
	}

	got := provisionWithBudget(t, silencedCreateProbe(t), provisionBudget, probeUnresolved, "link", "error", "hint")

	assertDiff(t, "outcome", want, got)
}

func silencedCreateProbe(t *testing.T) map[string]string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, startNATS(t, singleNATSNode).URLs()[0])
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == streamCreateProbe {
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
	return credsValues(t, proxy.URL(), rights.ProvisionerName, nil)
}

func TestAStoppedTokensCommandReportsTheStopNotTheProbe(t *testing.T) {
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
				Code:   exitFailure,
				Report: failurePrefix + "connect to NATS: " + context.Canceled.Error() + "\n",
			},
		},
		{
			name: "during the auth proof",
			args: args{
				values: func(t *testing.T, _ context.CancelFunc) map[string]string {
					return silencedCertUser(t, rights.TokensName, tokensDN)
				},
				stopOn: userInfoRequest,
			},
			want: commandOutcome{
				Code:   exitFailure,
				Report: failurePrefix + authProofPrefix + context.Canceled.Error() + "\n",
			},
		},
		{
			name: "during the deny probe",
			args: args{
				values: stoppedOnTheFirstSilencedProbe,
			},
			want: commandOutcome{
				Code:   exitFailure,
				Report: failurePrefix + "probe writes: " + context.Canceled.Error() + "\n",
			},
		},
		{
			name: "after the deny probe ran out of its budget",
			args: args{
				values: stopAfter(2*natsjs.ProbeBudget, silencedTokensProbe),
			},
			want: commandOutcome{
				Code: exitFailure,
				Report: failurePrefix + "link control: probe writes, unresolved [" +
					"$JS.API.STREAM.RESTORE.KV_ingest_tokens " +
					"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens " +
					"$JS.API.STREAM.PEER.REMOVE.KV_ingest_tokens " +
					"$JS.API.STREAM.PEER.EVACUATE.KV_ingest_tokens " +
					"$JS.API.STREAM.LEADER.STEPDOWN.KV_ingest_tokens " +
					"$JS.API.STREAM.CANCEL_MOVE.KV_ingest_tokens]: write probe unresolved\n" +
					"NATS did not answer the write probe on this link within " +
					natsjs.ProbeBudget.String() + silentProbeHint + "\n",
			},
		},
		{
			name: "after the auth proof ran out of its budget",
			args: args{
				values: stopAfter(2*natsjs.ProbeBudget, func(t *testing.T) map[string]string {
					return silencedCertUser(t, rights.TokensName, tokensDN)
				}),
			},
			want: commandOutcome{
				Code: exitFailure,
				Report: failurePrefix + authProofPrefix + "publish: request " + userInfoRequest + ": " +
					context.DeadlineExceeded.Error() + "\n" + authProbeUnresolvedHint + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := stoppedTokens(t, tt.args.values, tt.args.stopOn)

			assertDiff(t, "outcome", tt.want, got)
		})
	}
}

func stopAfter(
	after time.Duration,
	values func(t *testing.T) map[string]string,
) func(*testing.T, context.CancelFunc) map[string]string {
	return func(t *testing.T, stop context.CancelFunc) map[string]string {
		t.Helper()
		started := values(t)
		timer := time.AfterFunc(after, stop)
		t.Cleanup(func() {
			timer.Stop()
		})
		return started
	}
}

func silencedTokensProbe(t *testing.T) map[string]string {
	t.Helper()
	url := silencedProbes(t, startNATS(t, singleNATSNode).URLs()[0]).URL()
	return credsValues(t, url, rights.TokensName, nil)
}

func stoppedOnTheFirstSilencedProbe(t *testing.T, stop context.CancelFunc) map[string]string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, startNATS(t, singleNATSNode).URLs()[0])
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, streamAPIPrefix) {
			stop()
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
	return credsValues(t, proxy.URL(), rights.TokensName, nil)
}

type stopOnLine struct {
	written *bytes.Buffer
	marker  string
	stop    context.CancelFunc
}

func (w *stopOnLine) Write(line []byte) (int, error) {
	if w.marker != "" && bytes.Contains(line, []byte(w.marker)) {
		w.stop()
	}
	return w.written.Write(line)
}

func stoppedTokens(t *testing.T, values func(*testing.T, context.CancelFunc) map[string]string, stopOn string) commandOutcome {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stderr bytes.Buffer
	current := processOf(values(t, cancel))
	current.Args = []string{commandTokens, actionList}
	current.Stderr = &stopOnLine{
		written: &stderr,
		marker:  stopOn,
		stop:    cancel,
	}
	request, action, err := parseTokens(current)
	if err != nil {
		t.Fatalf("parseTokens: %v", err)
	}
	out, err := openTokenOutput(current, &request)
	if err != nil {
		t.Fatalf("openTokenOutput: %v", err)
	}

	code := out.failed(runTokens(ctx, &request, action, out))

	return commandOutcome{
		Code:   code,
		Report: failureLines(stderr.String()),
	}
}

func failureLines(stderr string) string {
	return strings.Join(lo.Filter(strings.SplitAfter(stderr, "\n"), func(line string, _ int) bool {
		return !strings.HasPrefix(line, "{")
	}), "")
}
