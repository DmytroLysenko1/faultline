package main

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	purgeTokenStream = natsjstest.StreamPurgeAPIPrefix + tokens.StreamName
	childStartCap    = 20 * time.Second
)

type childRun struct {
	code   int
	output string
}

func runIngesterChild(t *testing.T, env ...string) childRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), childStartCap)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], commandIngester)
	command.Env = append(os.Environ(),
		reexecFlag+"=1",
		envAPIAddr+"="+porttest.Loopback,
		envOTLPAddr+"="+porttest.Loopback,
		envOTLPHTTPAddr+"="+porttest.Loopback,
	)
	command.Env = append(command.Env, identityEnv(t, rights.IngesterName)...)
	command.Env = append(command.Env, env...)
	stderr := &logtest.Buffer{
		StopOn: logtest.Marker{
			Text: `"state":"` + string(rolestack.StateServing) + `"`,
			Stop: cancel,
		},
	}
	command.Stderr = stderr
	if err := command.Run(); err != nil && command.ProcessState == nil {
		t.Fatalf("run the ingester: %v", err)
	}
	if ctx.Err() != nil {
		t.Errorf("the ingester served or ran for %s, want the start to end at the write probe:\n%s", childStartCap, stderr)
	}
	return childRun{
		code:   command.ProcessState.ExitCode(),
		output: stderr.String(),
	}
}

func TestARoleThatCanDeleteTheTokenBucketExitsWithTwo(t *testing.T) {
	cluster := rightstest.StartOpened(t, rightstest.EveryLinkOpens(rights.IngesterName, purgeTokenStream))

	run := runIngesterChild(t, envNATSURL+"="+cluster.URLs()[0])

	difftest.Assert(t, "outcome", commandOutcome{
		Code:    exitConfig,
		Reports: oneReport,
	}, commandOutcome{
		Code:    run.code,
		Reports: strings.Count(run.output, `"msg":"`+selfalert.NATSWriteNotDenied+`"`),
	})
	if strings.Contains(run.output, "panic:") {
		t.Errorf("stderr carries a panic:\n%s", run.output)
	}
}
