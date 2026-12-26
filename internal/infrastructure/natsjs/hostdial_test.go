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
	unanswered := natsjstest.UnansweredName(t)
	options := quickOptions(t, unanswered.URL)
	options.Network = unanswered
	settings := natsunittest.Settings(t, options)

	waittest.Eventually(t, "a dial that ends with the failed lookup", func() bool {
		_, err := natsjs.Dial(t.Context(), settings)
		reason, _ := natsjs.Unreachable(err)
		return reason == natsjs.DialDNS
	})
}

func TestDialEachPassesANameTheResolverNeverAnswers(t *testing.T) {
	unanswered := natsjstest.UnansweredName(t)
	cluster := natsjstest.Start(t, singleNode)
	options := quickOptions(t, unanswered.URL, cluster.URLs()[0])
	options.Network = unanswered
	settings := natsunittest.Settings(t, options)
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
	unanswered := natsjstest.UnansweredName(t)
	mapped := natsjstest.NewMapped(t)
	cluster := natsjstest.Start(t, singleNode, natsjstest.ServeTLS(t, mapped.Authority, mapped.Server, false))
	options := quickOptions(t, cluster.URLs()[0], unanswered.URL)
	options.TLSCAFile = mapped.Authority.CAFile
	options.Network = unanswered
	link := natsunittest.Dial(t, options).Publish
	asked := unanswered.Asked()

	cluster.Stop(0)
	waittest.Eventually(t, "the hung name is looked up", func() bool {
		return unanswered.Asked() > asked
	})
	cluster.Restart(0)

	waittest.Eventually(t, "the link comes back", func() bool {
		return link.Reconnects.Load() == 1
	})
}
