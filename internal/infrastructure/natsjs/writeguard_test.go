package natsjs_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
)

const (
	reprobeAfter = 25 * time.Minute
	publishLink  = rightstest.PublishLink
	feedLink     = rightstest.FeedLink
)

type probeMarks struct {
	start  time.Time
	names  map[*natsjs.Link]string
	offset []time.Duration
	links  []string
}

func newProbeMarks(publish, feed *natsjs.Link) *probeMarks {
	return &probeMarks{
		start: time.Now(),
		names: map[*natsjs.Link]string{
			publish: publishLink,
			feed:    feedLink,
		},
	}
}

func (m *probeMarks) probe(_ context.Context, link *natsjs.Link) {
	m.offset = append(m.offset, time.Since(m.start))
	m.links = append(m.links, m.names[link])
}

func guardOf(reprobe <-chan *natsjs.Link, probe func(context.Context, *natsjs.Link)) *natsjs.WriteGuard {
	return &natsjs.WriteGuard{
		Period:     natsjs.ProbePeriod,
		RetryFirst: natsjs.RetryFirst,
		Reprobe:    reprobe,
		Probe:      probe,
		Connected:  natsjs.AlwaysConnected,
		Jitter:     natsjs.NoJitter,
	}
}

func TestTheGuardProbesEveryLinkEveryPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publish, feed := &natsjs.Link{}, &natsjs.Link{}
		marks := newProbeMarks(publish, feed)
		guard := guardOf(nil, marks.probe)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			guard.Run(ctx, []*natsjs.Link{
				publish,
				feed,
			})
		}()

		time.Sleep(2*natsjs.ProbePeriod + time.Minute)
		synctest.Wait()
		cancel()
		<-done

		wantOffsets := []time.Duration{
			natsjs.ProbePeriod,
			natsjs.ProbePeriod,
			2 * natsjs.ProbePeriod,
			2 * natsjs.ProbePeriod,
		}
		if diff := cmp.Diff(wantOffsets, marks.offset); diff != "" {
			t.Errorf("probe times (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff([]string{publishLink, feedLink, publishLink, feedLink}, marks.links); diff != "" {
			t.Errorf("probed links (-want +got):\n%s", diff)
		}
	})
}

func TestAReprobeRunsWithoutWaitingForTheTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publish, feed := &natsjs.Link{}, &natsjs.Link{}
		reprobe := make(chan *natsjs.Link, 1)
		marks := newProbeMarks(publish, feed)
		guard := guardOf(reprobe, marks.probe)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			guard.Run(ctx, []*natsjs.Link{publish})
		}()

		time.Sleep(reprobeAfter)
		reprobe <- feed
		synctest.Wait()
		cancel()
		<-done

		wantOffsets := []time.Duration{
			natsjs.ProbePeriod,
			2 * natsjs.ProbePeriod,
			reprobeAfter,
		}
		if diff := cmp.Diff(wantOffsets, marks.offset); diff != "" {
			t.Errorf("probe times (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff([]string{publishLink, publishLink, feedLink}, marks.links); diff != "" {
			t.Errorf("probed links (-want +got):\n%s", diff)
		}
	})
}

func TestTheGuardStopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publish := &natsjs.Link{}
		marks := newProbeMarks(publish, nil)
		guard := guardOf(nil, marks.probe)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			guard.Run(ctx, []*natsjs.Link{publish})
		}()

		cancel()
		<-done
		time.Sleep(2 * natsjs.ProbePeriod)

		if diff := cmp.Diff([]time.Duration(nil), marks.offset); diff != "" {
			t.Errorf("probes after cancel (-want +got):\n%s", diff)
		}
	})
}
