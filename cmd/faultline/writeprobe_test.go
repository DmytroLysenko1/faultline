package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/conntest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	purgeTokenStream       = "$JS.API.STREAM.PURGE.KV_ingest_tokens"
	publishClient          = ingesterInstance + "-publish"
	feedClient             = ingesterInstance + "-feed"
	controlClient          = ingesterInstance + "-control"
	probingStage           = "conn/write_probe"
	notDeniedEvent         = "nats.write_not_denied"
	inboxPrefixDeniedEvent = "nats.inbox_prefix_denied"
	inboxPrefixHint        = "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	probeUnresolved  = "nats.write_probe_unresolved"
	reconnectedEvent = "nats.reconnected"
	streamAPIPrefix  = "$JS.API.STREAM."
	tokenKeyPrefix   = "$KV.ingest_tokens."
	childStartCap    = 20 * time.Second
	userInfoRequest  = "$SYS.REQ.USER.INFO"
	clusterNodes     = 3
	silentProbeHint  = "; in a cluster the user needs publish on $SYS.REQ.USER.INFO " +
		"and a subscription on its own inbox; a pod restart repeats the probe"
	unreadScopeHint = "NATS did not name the account of the user of this link; " +
		"the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; " +
		"a pod restart repeats the probe"
)

type openByClient map[string][]string

func openedRights(open openByClient) func(string) (natsjstest.Rights, bool) {
	return func(clientName string) (natsjstest.Rights, bool) {
		granted, known := rightsByClientName(clientName)
		granted.PublishDeny = lo.Reject(granted.PublishDeny, func(deny string, _ int) bool {
			return coversAny(deny, open[clientName])
		})
		return granted, known
	}
}

func coversAny(deny string, opened []string) bool {
	return slices.ContainsFunc(opened, func(subject string) bool {
		return server.SubjectMatchesFilter(subject, deny)
	})
}

func startDenying(t *testing.T, open openByClient) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, singleNATSNode, natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: openedRights(open),
	}))
}

func everyLinkOpens(subject string) openByClient {
	return openByClient{
		publishClient: {subject},
		feedClient:    {subject},
		controlClient: {subject},
	}
}

func silencedProbes(t *testing.T, url string) *natsjstest.Proxy {
	t.Helper()
	proxy := natsjstest.StartProxy(t, url)
	proxy.Silence(streamAPIPrefix, tokenKeyPrefix)
	return proxy
}

func probedSetup(t *testing.T, url string) *natsConfig {
	return natsSetup(t, rights.IngesterName, url)
}

func startEnded(t *testing.T, cfg *natsConfig, logs *logtest.Buffer) rolestack.ExitCode {
	t.Helper()
	notify := signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := conntest.ConnOnly(t, cfg.connOptions(clock.System{}, nil), life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "the start ended or served", func() bool {
		return len(done) > 0 || life.Served()
	})
	if life.Served() {
		t.Errorf("the role served, want the start to end at the write probe")
		notify.Send()
	}
	return <-done
}

type childRun struct {
	code   int
	output string
	lines  []map[string]any
}

func runIngesterChild(t *testing.T, env ...string) childRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), childStartCap)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], commandIngester)
	command.Env = append(os.Environ(),
		reexecFlag+"=1",
		envAPIAddr+"="+porttest.Free(t),
		envOTLPAddr+"="+porttest.Free(t),
	)
	command.Env = append(command.Env, identityEnv(t, rights.IngesterName)...)
	command.Env = append(command.Env, env...)
	stderr, err := command.StderrPipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	run := readChild(t, command, bufio.NewScanner(stderr))
	if err := command.Wait(); err != nil && command.ProcessState == nil {
		t.Fatalf("wait: %v", err)
	}
	run.code = command.ProcessState.ExitCode()
	return run
}

func readChild(t *testing.T, command *exec.Cmd, scanner *bufio.Scanner) childRun {
	t.Helper()
	var run childRun
	for scanner.Scan() {
		run.output += scanner.Text() + "\n"
		line := map[string]any{}
		if json.Unmarshal(scanner.Bytes(), &line) != nil {
			continue
		}
		run.lines = append(run.lines, line)
		if line["state"] == string(rolestack.StateServing) {
			t.Errorf("the ingester served, want the start to end at the write probe")
			signalChild(t, command)
		}
	}
	return run
}

func TestARoleThatCanDeleteTheTokenBucketExitsWithTwo(t *testing.T) {
	cluster := startDenying(t, everyLinkOpens(purgeTokenStream))

	run := runIngesterChild(t, envNATSURL+"="+cluster.URLs()[0])

	difftest.Assert(t, "code", exitConfig, run.code)
	refused := lo.Filter(run.lines, func(line map[string]any, _ int) bool {
		return line["msg"] == notDeniedEvent
	})
	difftest.Assert(t, "refusals", []map[string]any{
		{
			"level": logtest.LevelError,
			"stage": probingStage,
			"link":  "publish",
			"open": []any{
				purgeTokenStream,
				"$JS.API.STREAM.PURGE.zz-probe",
			},
			"error": "link publish: probe writes, open [" + purgeTokenStream + " $JS.API.STREAM.PURGE.zz-probe]: " +
				"write to a guarded stream is not denied",
			"hint": hintWriteNotDenied,
		},
	}, logtest.Picked(refused, "level", "stage", "link", "open", "error", "hint"))
	if strings.Contains(run.output, "panic:") {
		t.Errorf("stderr carries a panic:\n%s", run.output)
	}
}

func TestEveryLinkIsProbed(t *testing.T) {
	tests := []struct {
		name   string
		client string
	}{
		{
			name:   "publish",
			client: publishClient,
		},
		{
			name:   "feed",
			client: feedClient,
		},
		{
			name:   "control",
			client: controlClient,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := startDenying(t, openByClient{
				tt.client: {purgeTokenStream},
			})
			logs := &logtest.Buffer{}

			code := startEnded(t, probedSetup(t, cluster.URLs()[0]), logs)

			rolestacktest.AssertCode(t, code, rolestack.ExitConfig, logs)
			difftest.Assert(t, "refusals", []map[string]any{
				{
					"link": tt.name,
					"open": []any{
						purgeTokenStream,
					},
				},
			}, logtest.Picked(logs.All(t, notDeniedEvent), "link", "open"))
		})
	}
}

func TestAnUnresolvedStartProbeExitsWithOne(t *testing.T) {
	silencedSubjects := []string{
		"$JS.API.STREAM.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.PURGE.KV_ingest_tokens",
		"$JS.API.STREAM.UPDATE.KV_ingest_tokens",
		"$JS.API.STREAM.CREATE.KV_ingest_tokens",
		"$JS.API.STREAM.RESTORE.KV_ingest_tokens",
		"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.PEER.REMOVE.KV_ingest_tokens",
		"$JS.API.STREAM.PEER.EVACUATE.KV_ingest_tokens",
		"$JS.API.STREAM.LEADER.STEPDOWN.KV_ingest_tokens",
		"$JS.API.STREAM.CANCEL_MOVE.KV_ingest_tokens",
		"$KV.ingest_tokens.zz-probe",
		"$JS.API.STREAM.CREATE.zz-probe",
		"$JS.API.STREAM.UPDATE.zz-probe",
		"$JS.API.STREAM.DELETE.zz-probe",
		"$JS.API.STREAM.RESTORE.zz-probe",
		"$JS.API.STREAM.MSG.DELETE.zz-probe",
		"$JS.API.STREAM.PURGE.DLQ",
		"$JS.API.STREAM.PURGE.KV_leases",
		"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
	}
	cluster := startDenying(t, nil)
	proxy := silencedProbes(t, cluster.URLs()[0])
	logs := &logtest.Buffer{}

	code := startEnded(t, probedSetup(t, proxy.URL()), logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
	failures := logs.All(t, probeUnresolved)
	difftest.Assert(t, "failures", []map[string]any{
		{
			"level": logtest.LevelError,
			"stage": probingStage,
			"link":  "publish",
			"error": "link publish: probe writes, unresolved [" + strings.Join(silencedSubjects, " ") + "]: " +
				"write probe unresolved",
			"hint": "NATS did not answer the write probe on this link within " +
				natsjs.ProbeBudget.String() + silentProbeHint,
			"unresolved": lo.ToAnySlice(silencedSubjects),
		},
	}, logtest.Picked(failures, "level", "stage", "link", "error", "hint", "unresolved"))
	logtest.AssertNoLine(t, logs, notDeniedEvent)
	logtest.AssertNoLine(t, logs, rolestack.EventStartFailed)
}

func TestAnUnreadableScopeExitsWithOneAndNamesTheAccountRead(t *testing.T) {
	logs := &logtest.Buffer{}

	code := startEnded(t, probedSetup(t, unreadScopeURL(t)), logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
	difftest.Assert(t, "failures", []map[string]any{
		{
			"level": logtest.LevelError,
			"stage": probingStage,
			"link":  "publish",
			"error": "link publish: probe writes: probe scope: $SYS.REQ.USER.INFO: user info names no account",
			"hint":  unreadScopeHint,
		},
	}, logtest.Picked(logs.All(t, probeUnresolved), "level", "stage", "link", "error", "hint", "unresolved"))
	logtest.AssertNoLine(t, logs, notDeniedEvent)
}

func TestASignalDuringTheStartProbeLogsNoUnresolvedLink(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	notify := signaltest.NewNotify()
	proxy.SilenceWhere(natsjstest.Prefixed(streamAPIPrefix), notify.Send)
	logs := &logtest.Buffer{}
	life := rolestack.NewLifecycle(logtest.Logger(logs))

	options := probedSetup(t, proxy.URL()).connOptions(clock.System{}, nil)
	role := conntest.ConnOnly(t, options, life, logtest.Logger(logs))
	stack := rolestacktest.With(role, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", probingStage, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, logs, probeUnresolved)
}

func TestAnInboxPrefixTheCredsDoNotAllowExitsWithTwo(t *testing.T) {
	cluster := startDenying(t, nil)
	cfg := probedSetup(t, cluster.URLs()[0])
	cfg.InboxPrefix = natsjs.RoleInboxPrefix(commandProcessor)
	logs := &logtest.Buffer{}

	code := startEnded(t, cfg, logs)

	rolestacktest.AssertCode(t, code, rolestack.ExitConfig, logs)
	difftest.Assert(t, "denials", []map[string]any{
		{
			"link":   "publish",
			"prefix": cfg.InboxPrefix,
			"hint":   inboxPrefixHint,
		},
	}, logtest.Picked(logs.All(t, inboxPrefixDeniedEvent), "link", "prefix", "hint"))
}

func TestAStopDuringAHangingProbeEndsWithinTheProbeBudget(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	logs := &logtest.Buffer{}
	notify := signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	options := probedSetup(t, proxy.URL()).connOptions(clock.System{}, nil)
	role := conntest.ConnOnly(t, options, life, logtest.Logger(logs))
	stack := rolestacktest.With(role, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	proxy.Silence(streamAPIPrefix, tokenKeyPrefix)

	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "a reconnect", func() bool {
		return len(logs.All(t, reconnectedEvent)) > 0
	})
	stopAt := time.Now()
	notify.Send()
	code := <-done

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	if elapsed := time.Since(stopAt); elapsed >= natsjs.ProbeBudget {
		t.Errorf("stop took %v, want the hanging probe cancelled within %v", elapsed, natsjs.ProbeBudget)
	}
}

func unreadScopeURL(t *testing.T) string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, startNATS(t, clusterNodes).URLs()[0])
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == userInfoRequest {
			return natsjstest.Answer([]byte(`{}`))
		}
		return natsjstest.Forward()
	})
	return proxy.URL()
}

func denyingURL(open openByClient) func(t *testing.T) string {
	return func(t *testing.T) string {
		return startDenying(t, open).URLs()[0]
	}
}

func TestALaterProbeNamesTheLinkAndWhatItFound(t *testing.T) {
	type args struct {
		url         func(t *testing.T) string
		inboxPrefix string
		event       string
		keys        []string
	}
	tests := []struct {
		name string
		args args
		want []map[string]any
	}{
		{
			name: "a lost inbox",
			args: args{
				url:         denyingURL(nil),
				inboxPrefix: "_INBOX.processor",
				event:       inboxPrefixDeniedEvent,
				keys: []string{
					"level",
					"link",
					"prefix",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level":  logtest.LevelError,
					"link":   "feed",
					"prefix": "_INBOX.processor",
					"hint":   inboxPrefixHint,
				},
			},
		},
		{
			name: "an open write",
			args: args{
				url:         denyingURL(everyLinkOpens(purgeTokenStream)),
				inboxPrefix: natsjs.RoleInboxPrefix(rights.IngesterName),
				event:       notDeniedEvent,
				keys: []string{
					"level",
					"link",
					"open",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level": logtest.LevelError,
					"link":  "feed",
					"open": []any{
						purgeTokenStream,
					},
					"hint": hintWriteNotDenied,
				},
			},
		},
		{
			name: "an unread account",
			args: args{
				url:         unreadScopeURL,
				inboxPrefix: natsjs.RoleInboxPrefix(rights.IngesterName),
				event:       probeUnresolved,
				keys: []string{
					"level",
					"stage",
					"link",
					"error",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level": logtest.LevelWarn,
					"stage": probingStage,
					"link":  "feed",
					"error": "link feed: probe writes: probe scope: $SYS.REQ.USER.INFO: user info names no account",
					"hint":  unreadScopeHint,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := natsSetup(t, rights.IngesterName, tt.args.url(t))
			cfg.InboxPrefix = tt.args.inboxPrefix
			logs := &logtest.Buffer{}
			conn := natsunittest.Dial(t, cfg.connOptions(clock.System{}, logtest.Logger(logs)))

			denied := natsjs.CheckDenied(t.Context(), conn.Feed, roleGuardsOf(t, rights.ProcessorName))
			reportGuard(t, logtest.Logger(logs), denied)

			if diff := cmp.Diff(tt.want, logtest.Picked(logs.All(t, tt.args.event), tt.args.keys...)); diff != "" {
				t.Errorf("%s lines (-want +got):\n%s", tt.args.event, diff)
			}
		})
	}
}

func TestEveryGuardedFamilyOpenToARoleExitsWithTwo(t *testing.T) {
	tests := []struct {
		name string
		open string
	}{
		{
			name: "a publish into the inboxes",
			open: natsjs.InboxDeny,
		},
		{
			name: "a stream create",
			open: natsjs.StreamWriteDeny()[0],
		},
		{
			name: "an account monitor request",
			open: natsjs.MonitorDeny()[0],
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := startDenying(t, everyLinkOpens(tt.open))
			logs := &logtest.Buffer{}

			code := startEnded(t, probedSetup(t, cluster.URLs()[0]), logs)

			rolestacktest.AssertCode(t, code, rolestack.ExitConfig, logs)
		})
	}
}

func reportGuard(t *testing.T, logger *slog.Logger, err error) {
	t.Helper()
	outcome, found := natsexit.GuardOutcome(err)
	if !found {
		return
	}
	rolestack.Report(t.Context(), logger, &outcome)
}
