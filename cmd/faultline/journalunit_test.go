package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	streamSubject    = "spans.p0"
	streamInfoPrefix = "$JS.API.STREAM.INFO."
	repeatedAsks     = 12
	foreignSubject   = "other.p0"
	fastStop         = 100 * time.Millisecond
)

func TestTheIngesterReadinessFollowsThePublishConnection(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	logger := logtest.Logger(logs)
	life := rolestack.NewLifecycle(logger)
	address := porttest.Free(t)
	setup := natsSetup(t, rights.IngesterName, cluster.URLs()...)
	role := &rolestack.Stack{}
	release := make(chan struct{})
	held := &rolestacktest.Layer{
		Name:     "held",
		StopHold: release,
	}
	routes := apiunit.WithProbes(role.Readiness(), apiunit.NoRoutes)
	role.Layers = append(
		[]rolestack.Layer{apiunit.Layer(&apiunit.Config{
			Address: address,
			Tracer:  noopTracer{},
			Logger:  logger,
		}, routes)},
		append(publishingLayers(t, setup, life, logs), held.Build(&logtest.EventLog{}))...,
	)
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "ready", func() bool {
		return statusOf(t, address, readyPath) == http.StatusOK
	})

	cluster.Stop(0)
	waittest.Eventually(t, "not ready without NATS", func() bool {
		return statusOf(t, address, readyPath) == http.StatusServiceUnavailable
	})
	cluster.Restart(0)
	waittest.Eventually(t, "ready again after the reconnect", func() bool {
		return statusOf(t, address, readyPath) == http.StatusOK
	})
	notify.Send()
	waittest.Eventually(
		t,
		"draining",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateDraining)),
	)

	draining := statusOf(t, address, readyPath)
	health := statusOf(t, address, healthPath)
	close(release)

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "ready and healthy while draining", []int{http.StatusServiceUnavailable, http.StatusOK}, []int{
		draining,
		health,
	})
}
