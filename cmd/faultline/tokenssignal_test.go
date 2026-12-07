package main

import (
	"bytes"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun/tokensruntest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/tokenscli/tokensclitest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const tokenPutPrefix = "$KV." + tokens.Bucket + "."

type issueChild struct {
	command *exec.Cmd
	stderr  bytes.Buffer
	exited  chan error
}

type issueExit struct {
	Signaled bool
	Code     int
	Grants   int
	Hinted   bool
	Revoked  bool
}

func startIssue(t *testing.T, url string, stdout *os.File) *issueChild {
	t.Helper()
	child := &issueChild{
		exited: make(chan error, 1),
	}
	child.command = exec.CommandContext(t.Context(), os.Args[0], commandTokens, actionIssue, "--stdout")
	child.command.Env = append(os.Environ(), reexecFlag+"=1", envNATSURL+"="+url)
	child.command.Env = append(child.command.Env, identityEnv(t, rights.TokensName)...)
	child.command.Stdout = stdout
	child.command.Stderr = &child.stderr
	if err := child.command.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() {
		child.exited <- child.command.Wait()
	}()
	return child
}

func (c *issueChild) signal(t *testing.T) {
	t.Helper()
	if err := c.command.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal: %v", err)
	}
}

func (c *issueChild) exit(t *testing.T, url string) issueExit {
	t.Helper()
	select {
	case waitErr := <-c.exited:
		t.Logf("wait: %v", waitErr)
	case <-time.After(tokensclitest.CommandExitLimit):
		if err := c.command.Process.Kill(); err != nil {
			t.Errorf("kill: %v", err)
		}
		t.Logf("wait after the kill: %v", <-c.exited)
		t.Fatalf("the command kept running %s after its signal; stderr %s", tokensclitest.CommandExitLimit, c.stderr.String())
	}
	status, _ := c.command.ProcessState.Sys().(syscall.WaitStatus)
	stderr := c.stderr.String()
	id := strings.Fields(strings.SplitN(stderr, "\n", 2)[0] + " _ _ _ _")[3]
	return issueExit{
		Signaled: status.Signaled(),
		Code:     c.command.ProcessState.ExitCode(),
		Grants:   len(tokensruntest.BucketGrants(t, url)),
		Hinted:   strings.Contains(stderr, "run faultline tokens revoke "+id+", then faultline tokens list"),
		Revoked:  strings.Contains(stderr, shownAndRevoked),
	}
}

func heldCompensation(t *testing.T, proxy *natsjstest.Proxy) (*atomic.Bool, *atomic.Bool, *natsjstest.HeldFrame) {
	t.Helper()
	purgeVerdict, purgeHeld := natsjstest.Hold()
	t.Cleanup(purgeHeld.Release)
	var registered, purging atomic.Bool
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, tokenPutPrefix) && registered.CompareAndSwap(false, true) {
			return natsjstest.LoseReply()
		}
		if strings.HasPrefix(f.Subject, tokenPurgePrefix) && purging.CompareAndSwap(false, true) {
			return purgeVerdict
		}
		return natsjstest.Forward()
	})
	return &registered, &purging, purgeHeld
}

func TestASignalDuringTheCompensationNeverLeavesTheTokenLive(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	registered, purging, purge := heldCompensation(t, proxy)
	child := startIssue(t, proxy.URL(), regularfiletest.Open(t))

	waittest.Eventually(t, "the register sent", registered.Load)
	child.signal(t)
	waittest.Eventually(t, "the compensation sent", purging.Load)
	purge.Release()

	difftest.Assert(t, "exit, grants left and hint", issueExit{
		Code:   exitFailure,
		Hinted: true,
	}, child.exit(t, cluster.URLs()[0]))
}
