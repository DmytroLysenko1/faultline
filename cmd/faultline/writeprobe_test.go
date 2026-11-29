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

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

const (
	deleteTokenBucket = "$JS.API.STREAM.DELETE.KV_ingest_tokens"
	publishClient     = testInstance + "-publish"
	feedClient        = testInstance + "-feed"
	controlClient     = testInstance + "-control"
	probingStage      = "conn/write_probe"
	notDeniedEvent    = "nats.write_not_denied"
	probeUnresolved   = "nats.write_probe_unresolved"
	streamAPIPrefix   = "$JS.API.STREAM."
	tokenKeyPrefix    = "$KV.ingest_tokens."
	childStartCap     = 20 * time.Second
	userInfoRequest   = "$SYS.REQ.USER.INFO"
	clusterNodes      = 3
	silentProbeHint   = "; in a cluster the user needs publish on $SYS.REQ.USER.INFO " +
		"and a subscription on its own inbox; a pod restart repeats the probe"
	unreadScopeHint = "NATS did not name the account of the user of this link; " +
		"the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; " +
		"a pod restart repeats the probe"
)

type denyByClient struct {
	open map[string][]string
}

func (d denyByClient) Check(client server.ClientAuthentication) bool {
	name := client.GetOpts().Name
	var deny []string
	if strings.HasPrefix(name, testInstance+"-") {
		deny = lo.Without(tokens.RoleDeny(), d.open[name]...)
	}
	client.RegisterUser(&server.User{
		Username: name,
		Permissions: &server.Permissions{
			Publish: &server.SubjectPermission{
				Deny: deny,
			},
		},
	})
	return true
}

func startDenying(t *testing.T, open map[string][]string) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, singleNATSNode, func(options *server.Options) {
		options.CustomClientAuthentication = denyByClient{
			open: open,
		}
	})
}

func everyLinkOpens(subject string) map[string][]string {
	return map[string][]string{
		publishClient: {subject},
		feedClient:    {subject},
		controlClient: {subject},
	}
}

func silencedProbes(t *testing.T, url string) *natsjstest.Proxy {
	t.Helper()
	proxy := natsjstest.StartProxy(t, url)
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, streamAPIPrefix) || strings.HasPrefix(f.Subject, tokenKeyPrefix) {
			return natsjstest.Drop()
		}
		return natsjstest.Forward()
	})
	return proxy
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
	cluster := startDenying(t, everyLinkOpens(deleteTokenBucket))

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
				deleteTokenBucket,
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
			name:   linkPublish,
			client: publishClient,
		},
		{
			name:   linkFeed,
			client: feedClient,
		},
		{
			name:   linkControl,
			client: controlClient,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := startDenying(t, map[string][]string{
				tt.client: {deleteTokenBucket},
			})
			logs := &logBuffer{}

			code := startEnded(t, probedSetup(cluster.URLs()[0], probeEnforce), logs)

			assertCode(t, code, exitConfig, logs)
			assertDiff(t, "refusals", []map[string]any{
				{
					"link": tt.name,
					"open": []any{
						deleteTokenBucket,
					},
				},
			}, picked(logs.all(t, notDeniedEvent), "link", "open"))
		})
	}
}

func TestAnUnresolvedStartProbeExitsWithOne(t *testing.T) {
	cluster := natsjstest.Start(t, singleNATSNode)
	proxy := silencedProbes(t, cluster.URLs()[0])
	logs := &logBuffer{}

	code := startEnded(t, probedSetup(proxy.URL(), probeEnforce), logs)

	assertCode(t, code, exitFailure, logs)
	failures := logs.all(t, probeUnresolved)
	assertDiff(t, "failures", []map[string]any{
		{
			"level": levelError,
			"stage": probingStage,
			"link":  linkPublish,
			"error": "link publish: probe writes: write probe unresolved",
			"hint":  "NATS did not answer the write probe on this link within " + natsjs.ProbeBudget.String() + silentProbeHint,
		},
	}, picked(failures, "level", "stage", "link", "error", "hint"))
	for _, line := range failures {
		if unresolved, _ := line["unresolved"].([]any); !slices.Contains(unresolved, any(deleteTokenBucket)) {
			t.Errorf("unresolved = %v, want the silenced %s among them", line["unresolved"], deleteTokenBucket)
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
			"link":  linkPublish,
			"error": "link publish: probe writes: probe scope: $SYS.REQ.USER.INFO: user info names no account",
			"hint":  unreadScopeHint,
		},
	}, picked(logs.all(t, probeUnresolved), "level", "stage", "link", "error", "hint", "unresolved"))
	assertNoLine(t, logs, notDeniedEvent)
}

func TestASignalDuringTheWarnProbeLogsNoUnresolvedLink(t *testing.T) {
	cluster := natsjstest.Start(t, singleNATSNode)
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
	cluster := startDenying(t, everyLinkOpens(deleteTokenBucket))
	logs := &logBuffer{}

	servedThenStopped(t, probedSetup(cluster.URLs()[0], probeWarn), logs)

	open := []any{
		deleteTokenBucket,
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
	cluster := natsjstest.Start(t, singleNATSNode)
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
		if unresolved, _ := line["unresolved"].([]any); !slices.Contains(unresolved, any(deleteTokenBucket)) {
			t.Errorf("unresolved = %v, want the silenced %s among them", line["unresolved"], deleteTokenBucket)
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
