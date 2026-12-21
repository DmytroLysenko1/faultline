package main

import (
	"sync/atomic"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensunit"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const tokenStreamInfo = natsjstest.StreamInfoAPIPrefix + tokens.StreamName

func TestASignalWhileTheTokenDirectoryOpensExitsZero(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	grantTestToken(t, defaultTenant, cluster.URLs()...)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	verdict, held := natsjstest.Hold()
	t.Cleanup(held.Release)
	var seen atomic.Bool
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == tokenStreamInfo && seen.CompareAndSwap(false, true) {
			return verdict
		}
		return natsjstest.Forward()
	})
	logs := &logtest.Buffer{}
	setup, _, _ := ingesterOn(t, []string{proxy.URL()})
	notify, done, _ := launchIngester(t, setup, logs)
	waittest.Eventually(t, "the held token stream info", seen.Load)

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", tokensunit.StageAwaitTokens, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, logs, rolestack.EventStartFailed)
	logtest.AssertNoLine(t, logs, tokensunit.EventTokenWaitPrefix+streamwait.ReasonJetStreamUnavailable)
}
