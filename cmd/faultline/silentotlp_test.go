package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

func TestASilentOTLPConnectionDoesNotFailTheIngesterStop(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup := ingesterOn(t, cluster.URLs())
	notify, done, life := serveIngester(t, setup, logs)
	waittest.Eventually(t, "serving", life.Served)
	otlpAddress := otlpAddressOf(t, logs)
	silent := porttest.Dial(t, otlpAddress)
	if !otlptest.Answers(t, silent) {
		t.Fatal("the silent connection was not accepted")
	}

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
	logtest.AssertNoLine(t, logs, rolestack.EventForcedStop)
}
