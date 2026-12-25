package natsjs_test

import (
	"context"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

func TestADialOfANameTheResolverNeverAnswersEndsAsDNS(t *testing.T) {
	unanswered := natsjstest.UnansweredLookup(t)
	settings := natsunittest.Settings(t, quickOptions(t, unanswered.URL))

	_, err := natsjs.Dial(t.Context(), settings)

	reason, unreachable := natsjs.Unreachable(err)
	difftest.Assert(t, "class of the hung lookup", reachableAs(natsjs.DialDNS), classified{
		Reason:      reason,
		Unreachable: unreachable,
	})
}

func TestDialEachPassesANameTheResolverNeverAnswers(t *testing.T) {
	unanswered := natsjstest.UnansweredLookup(t)
	cluster := natsjstest.Start(t, singleNode)
	settings := natsunittest.Settings(t, quickOptions(t, unanswered.URL, cluster.URLs()[0]))
	ctx, cancel := context.WithTimeout(t.Context(), waittest.Within)
	defer cancel()

	report, err := natsjs.DialEach(ctx, settings)
	if err != nil {
		t.Fatalf("DialEach: %v", err)
	}

	difftest.Assert(t, "failures", []probed{
		{
			Host:   natsjstest.HostPort(t, unanswered.URL),
			Reason: natsjs.DialDNS,
		},
	}, probedOf(report.Failures))
	difftest.Assert(t, "the other server is reached", true, report.Reached)
}

func TestALiveLinkReconnectsPastANameTheResolverNeverAnswers(t *testing.T) {
	unanswered := natsjstest.UnansweredLookup(t)
	mapped := natsjstest.NewMapped(t)
	cluster := natsjstest.Start(t, singleNode, natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, false))
	options := quickOptions(t, cluster.URLs()[0], unanswered.URL)
	options.TLSCAFile = mapped.Authority.CAFile
	link := natsunittest.Dial(t, options).Publish
	asked := unanswered.Accepted()

	cluster.Stop(0)
	waittest.Eventually(t, "the hung name is looked up", func() bool {
		return unanswered.Accepted() > asked
	})
	cluster.Restart(0)

	waittest.Eventually(t, "the link comes back", func() bool {
		return link.Reconnects.Load() == 1
	})
}
