package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

const (
	purgeTokenStream       = "$JS.API.STREAM.PURGE.KV_ingest_tokens"
	publishClient          = testInstance + "-publish"
	feedClient             = testInstance + "-feed"
	controlClient          = testInstance + "-control"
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

type denyByClient struct {
	open openByClient
}

func (d denyByClient) Check(client server.ClientAuthentication) bool {
	name := client.GetOpts().Name
	permissions := &server.Permissions{}
	if strings.HasPrefix(name, testInstance+"-") {
		permissions = roleRights(d.open[name])
	}
	client.RegisterUser(&server.User{
		Username:    name,
		Permissions: permissions,
	})
	return true
}

type monitorDenied struct{}

func (monitorDenied) Check(client server.ClientAuthentication) bool {
	client.RegisterUser(&server.User{
		Username: client.GetOpts().Name,
		Permissions: &server.Permissions{
			Publish: &server.SubjectPermission{
				Deny: natsjs.MonitorDeny(),
			},
		},
	})
	return true
}

func startMonitorDenied(t *testing.T) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, singleNATSNode, func(options *server.Options) {
		options.CustomClientAuthentication = monitorDenied{}
	})
}

func roleRights(open []string) *server.Permissions {
	deny := slices.Concat(
		tokens.RoleDeny(),
		[]string{natsjs.InboxDeny},
		natsjs.StreamWriteDeny(),
		natsjs.StreamDestroyDeny(lease.Bucket, checkpoint.PointerBucket),
		natsjs.MonitorDeny(),
	)
	return &server.Permissions{
		Publish: &server.SubjectPermission{
			Deny: lo.Without(deny, open...),
		},
		Subscribe: &server.SubjectPermission{
			Allow: natsjs.RoleSubAllow(commandIngester),
			Deny:  natsjs.RoleSubDeny(tokens.IsolatedAPIPrefix),
		},
	}
}

func startDenying(t *testing.T, open openByClient) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, singleNATSNode, func(options *server.Options) {
		options.CustomClientAuthentication = denyByClient{
			open: open,
		}
	})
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
	silenceStreamAPI(proxy)
	return proxy
}

func silenceStreamAPI(proxy *natsjstest.Proxy) {
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, streamAPIPrefix) || strings.HasPrefix(f.Subject, tokenKeyPrefix) {
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
}

func probedSetup(url string, mode probeMode) *natsConfig {
	cfg := natsSetup(url)
	cfg.WriteProbe = mode
	return cfg
}

func startEnded(t *testing.T, cfg *natsConfig, logs *logBuffer) int {
	t.Helper()
	notify := newFakeNotify()
	life := newLifecycle(testLogger(logs))
	done := launchRoleWith(t, connOnly(cfg, life, logs), notify.notify, life)
	eventually(t, "the start ended or served", func() bool {
		return len(done) > 0 || life.Served()
	})
	if life.Served() {
		t.Errorf("the role served, want the start to end at the write probe")
		notify.send()
	}
	return <-done
}

func servedThenStopped(t *testing.T, cfg *natsConfig, logs *logBuffer) {
	t.Helper()
	notify := newFakeNotify()
	life := newLifecycle(testLogger(logs))
	done := launchRoleWith(t, connOnly(cfg, life, logs), notify.notify, life)
	eventually(t, "serving", life.Served)
	notify.send()
	assertCode(t, <-done, exitOK, logs)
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
		envInstance+"="+testInstance,
		envNATSInboxPrefix+"="+testInboxPrefix,
		envAPIAddr+"="+localAddress(t),
		envOTLPAddr+"="+localAddress(t),
	)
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
		if line["state"] == string(stateServing) {
			t.Errorf("the ingester served, want the start to end at the write probe")
			signalChild(t, command)
		}
	}
	return run
}

func TestARoleThatCanDeleteTheTokenBucketExitsWithTwo(t *testing.T) {
	cluster := startDenying(t, everyLinkOpens(purgeTokenStream))

	run := runIngesterChild(t, envNATSURL+"="+cluster.URLs()[0])

	assertDiff(t, "code", exitConfig, run.code)
	refused := lo.Filter(run.lines, func(line map[string]any, _ int) bool {
		return line["msg"] == notDeniedEvent
	})
	assertDiff(t, "refusals", []map[string]any{
		{
			"level": levelError,
			"stage": probingStage,
			"link":  "publish",
			"open": []any{
				purgeTokenStream,
			},
			"error": "link publish: probe writes: write to a guarded stream is not denied",
			"hint":  hintWriteNotDenied,
		},
	}, picked(refused, "level", "stage", "link", "open", "error", "hint"))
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
			logs := &logBuffer{}

			code := startEnded(t, probedSetup(cluster.URLs()[0], probeEnforce), logs)

			assertCode(t, code, exitConfig, logs)
			assertDiff(t, "refusals", []map[string]any{
				{
					"link": tt.name,
					"open": []any{
						purgeTokenStream,
					},
				},
			}, picked(logs.all(t, notDeniedEvent), "link", "open"))
		})
	}
}

func TestAnUnresolvedStartProbeExitsWithOne(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := silencedProbes(t, cluster.URLs()[0])
	logs := &logBuffer{}

	code := startEnded(t, probedSetup(proxy.URL(), probeEnforce), logs)

	assertCode(t, code, exitFailure, logs)
	failures := logs.all(t, probeUnresolved)
	assertDiff(t, "failures", []map[string]any{
		{
			"level": levelError,
			"stage": probingStage,
			"link":  "publish",
			"error": "link publish: probe writes: write probe unresolved",
			"hint":  "NATS did not answer the write probe on this link within " + natsjs.ProbeBudget.String() + silentProbeHint,
		},
	}, picked(failures, "level", "stage", "link", "error", "hint"))
	for _, line := range failures {
		if unresolved, _ := line["unresolved"].([]any); !slices.Contains(unresolved, any(purgeTokenStream)) {
			t.Errorf("unresolved = %v, want the silenced %s among them", line["unresolved"], purgeTokenStream)
		}
	}
	assertNoLine(t, logs, notDeniedEvent)
	assertNoLine(t, logs, eventStartFailed)
}

func TestAnUnreadableScopeExitsWithOneAndNamesTheAccountRead(t *testing.T) {
	cluster := natsjstest.Start(t, clusterNodes)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == userInfoRequest {
			return natsjstest.Answer([]byte(`{}`))
		}
		return natsjstest.Forward()
	})
	logs := &logBuffer{}

	code := startEnded(t, probedSetup(proxy.URL(), probeEnforce), logs)

	assertCode(t, code, exitFailure, logs)
	assertDiff(t, "failures", []map[string]any{
		{
			"level": levelError,
			"stage": probingStage,
			"link":  "publish",
			"error": "link publish: probe writes: probe scope: $SYS.REQ.USER.INFO: user info names no account",
			"hint":  unreadScopeHint,
		},
	}, picked(logs.all(t, probeUnresolved), "level", "stage", "link", "error", "hint", "unresolved"))
	assertNoLine(t, logs, notDeniedEvent)
}

func TestASignalDuringTheWarnProbeLogsNoUnresolvedLink(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	notify := newFakeNotify()
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, streamAPIPrefix) {
			notify.send()
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
	logs := &logBuffer{}
	life := newLifecycle(testLogger(logs))

	done := launchRoleWith(t, connOnly(probedSetup(proxy.URL(), probeWarn), life, logs), notify.notify, life)

	assertCode(t, <-done, exitOK, logs)
	assertDiff(t, "canceled stage", probingStage, logs.event(t, eventStartCanceled)["stage"])
	assertNoLine(t, logs, probeUnresolved)
}

func TestTheWarnModeStartsDespiteAnOpenWrite(t *testing.T) {
	cluster := startDenying(t, everyLinkOpens(purgeTokenStream))
	logs := &logBuffer{}

	servedThenStopped(t, probedSetup(cluster.URLs()[0], probeWarn), logs)

	open := []any{
		purgeTokenStream,
	}
	assertDiff(t, "warnings", []map[string]any{
		{
			"level": levelWarn,
			"link":  "publish",
			"open":  open,
		},
		{
			"level": levelWarn,
			"link":  "feed",
			"open":  open,
		},
		{
			"level": levelWarn,
			"link":  "control",
			"open":  open,
		},
	}, picked(logs.all(t, notDeniedEvent), "level", "link", "open"))
}

func TestTheWarnModeStartsDespiteAnUnresolvedProbe(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := silencedProbes(t, cluster.URLs()[0])
	logs := &logBuffer{}

	servedThenStopped(t, probedSetup(proxy.URL(), probeWarn), logs)

	assertDiff(t, "warnings", []map[string]any{
		{
			"level": levelWarn,
			"link":  "publish",
		},
		{
			"level": levelWarn,
			"link":  "feed",
		},
		{
			"level": levelWarn,
			"link":  "control",
		},
	}, picked(logs.all(t, probeUnresolved), "level", "link"))
	for _, line := range logs.all(t, probeUnresolved) {
		if unresolved, _ := line["unresolved"].([]any); !slices.Contains(unresolved, any(purgeTokenStream)) {
			t.Errorf("unresolved = %v, want the silenced %s among them", line["unresolved"], purgeTokenStream)
		}
	}
	assertNoLine(t, logs, notDeniedEvent)
}

func TestAnUnknownWriteProbeModeExitsWithTwo(t *testing.T) {
	run := runIngesterChild(t, envNATSURL+"="+missingNATSHost, envNATSWriteProbe+"=strict")

	assertDiff(t, "code", exitConfig, run.code)
	if want := `NATS_WRITE_PROBE: unknown value "strict", want enforce or warn`; !strings.Contains(run.output, want) {
		t.Errorf("stderr = %q, want it to contain %q", run.output, want)
	}
	if strings.Contains(run.output, "panic:") {
		t.Errorf("stderr carries a panic:\n%s", run.output)
	}
}

func TestTheWriteProbeModeIsEnforceOrWarn(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    probeMode
		wantErr error
	}{
		{
			name: "enforce",
			raw:  "enforce",
			want: probeEnforce,
		},
		{
			name: "warn",
			raw:  "warn",
			want: probeWarn,
		},
		{
			name:    "strict",
			raw:     "strict",
			want:    probeEnforce,
			wantErr: errUnknownChoice,
		},
		{
			name:    "an upper-case warn",
			raw:     "WARN",
			want:    probeEnforce,
			wantErr: errUnknownChoice,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadNATS(environment(map[string]string{
				envNATSURL:        testNATSURL,
				envNATSWriteProbe: tt.raw,
			}), podHostname)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("loadNATS = %v, want %v", err, tt.wantErr)
			}
			assertDiff(t, "mode", tt.want, got.WriteProbe)
		})
	}
}

func TestAnInboxPrefixTheCredsDoNotAllowExitsWithTwo(t *testing.T) {
	tests := []struct {
		name string
		mode probeMode
	}{
		{
			name: "enforce",
			mode: probeEnforce,
		},
		{
			name: "warn",
			mode: probeWarn,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := startDenying(t, nil)
			cfg := probedSetup(cluster.URLs()[0], tt.mode)
			cfg.InboxPrefix = natsjs.RoleInboxPrefix(commandProcessor)
			logs := &logBuffer{}

			code := startEnded(t, cfg, logs)

			assertCode(t, code, exitConfig, logs)
			assertDiff(t, "denials", []map[string]any{
				{
					"link":   "publish",
					"prefix": cfg.InboxPrefix,
					"hint":   inboxPrefixHint,
				},
			}, picked(logs.all(t, inboxPrefixDeniedEvent), "link", "prefix", "hint"))
		})
	}
}

func TestAStopDuringAHangingProbeEndsWithinTheProbeBudget(t *testing.T) {
	cluster := startDenying(t, nil)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	logs := &logBuffer{}
	notify := newFakeNotify()
	life := newLifecycle(testLogger(logs))
	done := launchRoleWith(t, connOnly(probedSetup(proxy.URL(), probeWarn), life, logs), notify.notify, life)
	eventually(t, "serving", life.Served)
	silenceStreamAPI(proxy)

	cluster.Stop(0)
	cluster.Restart(0)
	eventually(t, "a reconnect", func() bool {
		return len(logs.all(t, reconnectedEvent)) > 0
	})
	stopAt := time.Now()
	notify.send()
	code := <-done

	assertCode(t, code, exitOK, logs)
	if elapsed := time.Since(stopAt); elapsed >= natsjs.ProbeBudget {
		t.Errorf("stop took %v, want the hanging probe cancelled within %v", elapsed, natsjs.ProbeBudget)
	}
}

func TestALaterProbeNamesTheLinkAndWhatItFound(t *testing.T) {
	type args struct {
		open        openByClient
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
				inboxPrefix: "_INBOX.processor",
				event:       "nats.inbox_prefix_denied",
				keys: []string{
					"level",
					"link",
					"prefix",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level":  "ERROR",
					"link":   "feed",
					"prefix": "_INBOX.processor",
					"hint":   inboxPrefixHint,
				},
			},
		},
		{
			name: "an open write",
			args: args{
				open:        everyLinkOpens(purgeTokenStream),
				inboxPrefix: testInboxPrefix,
				event:       "nats.write_not_denied",
				keys: []string{
					"level",
					"link",
					"open",
				},
			},
			want: []map[string]any{
				{
					"level": "WARN",
					"link":  "feed",
					"open": []any{
						"$JS.API.STREAM.PURGE.KV_ingest_tokens",
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := startDenying(t, tt.args.open)
			cfg := natsSetup(cluster.URLs()[0])
			cfg.InboxPrefix = tt.args.inboxPrefix
			logs := &logBuffer{}
			_, unit := connLayer(cfg, newLifecycle(testLogger(logs)), testLogger(logs))
			conn, err := unit.dial(t.Context())
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			unit.conn = conn
			t.Cleanup(func() {
				if err := conn.Close(context.WithoutCancel(t.Context())); err != nil {
					t.Errorf("Close: %v", err)
				}
			})

			unit.guardLink(t.Context(), conn.Feed)

			if diff := cmp.Diff(tt.want, picked(logs.all(t, tt.args.event), tt.args.keys...)); diff != "" {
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
			logs := &logBuffer{}

			code := startEnded(t, probedSetup(cluster.URLs()[0], probeEnforce), logs)

			assertCode(t, code, exitConfig, logs)
		})
	}
}
