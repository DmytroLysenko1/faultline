package main

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
)

const (
	purgeTokenStream = "$JS.API.STREAM.PURGE.KV_ingest_tokens"
	probingStage     = "conn/write_probe"
	notDeniedEvent   = "nats.write_not_denied"
	probeUnresolved  = "nats.write_probe_unresolved"
	streamAPIPrefix  = "$JS.API.STREAM."
	childStartCap    = 20 * time.Second
	userInfoRequest  = "$SYS.REQ.USER.INFO"
	clusterNodes     = 3
	silentProbeHint  = "; in a cluster the user needs publish on $SYS.REQ.USER.INFO " +
		"and a subscription on its own inbox; a pod restart repeats the probe"
)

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
	cluster := rightstest.StartOpened(t, rightstest.EveryLinkOpens(rights.IngesterName, purgeTokenStream))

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
