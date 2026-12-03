package natsjs_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	unanswered      = false
	answered        = true
	retryWatch      = 9 * time.Minute
	feedReprobeStep = time.Second
	feedReprobesFor = 16 * time.Second
	failsAgainAt    = 5 * time.Minute
	jitterUpNumer   = 6
	jitterUpDenom   = 5
)

type scriptedProbe struct {
	start   time.Time
	scripts map[*natsjs.Link][]bool
	offsets map[*natsjs.Link][]time.Duration
	staleAt time.Duration
}

func newScriptedProbe(scripts map[*natsjs.Link][]bool) *scriptedProbe {
	return &scriptedProbe{
		start:   time.Now(),
		scripts: scripts,
		offsets: map[*natsjs.Link][]time.Duration{},
	}
}

func (p *scriptedProbe) probe(_ context.Context, link *natsjs.Link) {
	elapsed := time.Since(p.start)
	p.offsets[link] = append(p.offsets[link], elapsed)
	if p.next(link) {
		link.UnresolvedStreak.Store(0)
		return
	}
	if link.UnresolvedStreak.Add(1) == natsjs.StaleStreak {
		p.staleAt = elapsed
	}
}

func (p *scriptedProbe) next(link *natsjs.Link) bool {
	script := p.scripts[link]
	if len(script) == 0 {
		return answered
	}
	outcome := script[0]
	if len(script) > 1 {
		p.scripts[link] = script[1:]
	}
	return outcome
}

type reprobeAt struct {
	at   time.Duration
	link *natsjs.Link
}

type retryLinks struct {
	publish *natsjs.Link
	feed    *natsjs.Link
}

func retrySchedule(links retryLinks, failAgain, feedEverySecond bool) []reprobeAt {
	schedule := []reprobeAt{
		{
			at:   0,
			link: links.publish,
		},
	}
	if failAgain {
		schedule = append(schedule, reprobeAt{
			at:   failsAgainAt,
			link: links.publish,
		})
	}
	if !feedEverySecond {
		return schedule
	}
	for at := feedReprobeStep; at <= feedReprobesFor; at += feedReprobeStep {
		schedule = append(schedule, reprobeAt{
			at:   at,
			link: links.feed,
		})
	}
	slices.SortStableFunc(schedule, func(a, b reprobeAt) int {
		return int(a.at - b.at)
	})
	return schedule
}

func runGuard(t *testing.T, guard *natsjs.WriteGuard, reprobe chan<- *natsjs.Link, links retryLinks,
	schedule []reprobeAt, runFor time.Duration,
) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		guard.Run(ctx, []*natsjs.Link{
			links.publish,
			links.feed,
		})
	}()
	start := time.Now()
	for _, event := range schedule {
		time.Sleep(event.at - time.Since(start))
		reprobe <- event.link
	}
	time.Sleep(runFor - time.Since(start))
	synctest.Wait()
	cancel()
	<-done
}

func jitterUp(delay time.Duration) time.Duration {
	return delay * jitterUpNumer / jitterUpDenom
}

func neverConnected(*natsjs.Link) bool {
	return false
}

func TestTheGuardRetriesAnUnansweredLinkWithBackoff(t *testing.T) {
	type args struct {
		script          []bool
		jitter          func(time.Duration) time.Duration
		connected       func(*natsjs.Link) bool
		failAgain       bool
		feedEverySecond bool
		runFor          time.Duration
	}
	type want struct {
		publish []time.Duration
		feed    []time.Duration
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "delays double from 5 s and stop at 60 s",
			args: args{
				script:    []bool{unanswered},
				jitter:    natsjs.NoJitter,
				connected: natsjs.AlwaysConnected,
				runFor:    200 * time.Second,
			},
			want: want{
				publish: []time.Duration{0, 5 * time.Second, 15 * time.Second, 35 * time.Second, 75 * time.Second,
					135 * time.Second, 195 * time.Second},
			},
		},
		{
			name: "a pinned +20 percent jitter stretches every delay",
			args: args{
				script:    []bool{unanswered},
				jitter:    jitterUp,
				connected: natsjs.AlwaysConnected,
				runFor:    50 * time.Second,
			},
			want: want{
				publish: []time.Duration{0, 6 * time.Second, 18 * time.Second, 42 * time.Second},
			},
		},
		{
			name: "a clean probe stops the retry and the next miss starts again from 5 s",
			args: args{
				script:    []bool{unanswered, unanswered, answered, unanswered, answered},
				jitter:    natsjs.NoJitter,
				connected: natsjs.AlwaysConnected,
				failAgain: true,
				runFor:    retryWatch,
			},
			want: want{
				publish: []time.Duration{0, 5 * time.Second, 15 * time.Second, failsAgainAt, failsAgainAt + 5*time.Second},
			},
		},
		{
			name: "a disconnected link is not retried",
			args: args{
				script:    []bool{unanswered},
				jitter:    natsjs.NoJitter,
				connected: neverConnected,
				runFor:    retryWatch,
			},
			want: want{
				publish: []time.Duration{0},
			},
		},
		{
			name: "a reprobe of another link every second does not push the armed retry back",
			args: args{
				script:          []bool{unanswered},
				jitter:          natsjs.NoJitter,
				connected:       natsjs.AlwaysConnected,
				feedEverySecond: true,
				runFor:          20 * time.Second,
			},
			want: want{
				publish: []time.Duration{0, 5 * time.Second, 15 * time.Second},
				feed: []time.Duration{1 * time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second,
					5 * time.Second, 6 * time.Second, 7 * time.Second, 8 * time.Second, 9 * time.Second,
					10 * time.Second, 11 * time.Second, 12 * time.Second, 13 * time.Second, 14 * time.Second,
					15 * time.Second, 16 * time.Second},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				links := retryLinks{
					publish: &natsjs.Link{},
					feed:    &natsjs.Link{},
				}
				scripted := newScriptedProbe(map[*natsjs.Link][]bool{
					links.publish: tt.args.script,
				})
				reprobe := make(chan *natsjs.Link, 1)
				guard := guardOf(reprobe, scripted.probe)
				guard.Jitter = tt.args.jitter
				guard.Connected = tt.args.connected
				schedule := retrySchedule(links, tt.args.failAgain, tt.args.feedEverySecond)

				runGuard(t, guard, reprobe, links, schedule, tt.args.runFor)

				got := want{
					publish: scripted.offsets[links.publish],
					feed:    scripted.offsets[links.feed],
				}
				if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
					t.Errorf("probe times (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheStaleAlertTimingComesFromStaleStreak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		links := retryLinks{
			publish: &natsjs.Link{},
			feed:    &natsjs.Link{},
		}
		scripted := newScriptedProbe(map[*natsjs.Link][]bool{
			links.publish: {unanswered},
		})
		reprobe := make(chan *natsjs.Link, 1)

		runGuard(t, guardOf(reprobe, scripted.probe), reprobe, links, retrySchedule(links, false, false), time.Minute)

		if diff := cmp.Diff(15*time.Second, scripted.staleAt); diff != "" {
			t.Errorf("stale streak reached at (-want +got):\n%s", diff)
		}
	})
}
