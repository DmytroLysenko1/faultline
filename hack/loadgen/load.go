package main

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	firstBackoff  = time.Second
	backoffGrowth = 1.5
	maxBackoff    = 30 * time.Second
	giveUpAfter   = 5 * time.Minute
	p50           = 0.50
	p99           = 0.99
)

type expectedEdge struct {
	edge
	Calls        int `json:"calls"`
	UnknownCalls int `json:"unknown_calls"`
}

type result struct {
	StartedAtMs      int64          `json:"started_at_ms"`
	MeasuredFromMs   int64          `json:"measured_from_ms"`
	MeasuredToMs     int64          `json:"measured_to_ms"`
	SpansPerRequest  int            `json:"spans_per_request"`
	BytesPerRequest  int            `json:"bytes_per_request"`
	Requests         int            `json:"requests"`
	Unknown          int            `json:"unknown"`
	Refused          int            `json:"refused"`
	Retries          int            `json:"retries"`
	RejectedSpans    int64          `json:"rejected_spans"`
	Observed         int            `json:"observed"`
	UnknownObserved  int            `json:"unknown_observed"`
	Matched          int            `json:"matched"`
	MeasuredRequests int            `json:"measured_requests"`
	Unsent           int            `json:"unsent"`
	P50Ms            float64        `json:"p50_ms"`
	P99Ms            float64        `json:"p99_ms"`
	Answers          map[string]int `json:"answers"`
	Edges            []expectedEdge `json:"edges"`
}

type ending int

const (
	endedAccepted ending = iota
	endedUnknown
	endedRefused
)

type tally struct {
	accepted  []int
	unknown   []int
	refused   int
	retries   int
	rejected  int64
	measured  int
	answers   map[string]int
	latencies []time.Duration
}

func newTally(graphs int) *tally {
	return &tally{
		accepted: make([]int, graphs),
		unknown:  make([]int, graphs),
		answers:  map[string]int{},
	}
}

type timeSource interface {
	Now() time.Time
}

type load struct {
	clock     timeSource
	options   *options
	templates []template
	began     time.Time
	firstID   uint64
	issued    atomic.Uint64
}

func generate(ctx context.Context, source timeSource, o *options) (*result, error) {
	templates, err := loadTemplates(o.Recorded, o.Graphs)
	if err != nil {
		return nil, err
	}
	began := source.Now()
	current := &load{
		clock:     source,
		options:   o,
		templates: templates,
		began:     began,
		firstID:   uint64(began.UnixNano()),
	}
	total, err := current.run(ctx)
	if err := errors.Join(err, ctx.Err()); err != nil {
		return nil, err
	}
	return current.result(total), nil
}

func (l *load) run(ctx context.Context) (*tally, error) {
	senders := make([]sender, l.options.Workers)
	for index := range senders {
		opened, err := newSender(l.options)
		if err != nil {
			return nil, errors.Join(err, closed(senders[:index]))
		}
		senders[index] = opened
	}
	return l.drive(ctx, senders)
}

func (l *load) drive(ctx context.Context, senders []sender) (*tally, error) {
	tallies := make([]*tally, len(senders))
	var workers sync.WaitGroup
	for index := range senders {
		tallies[index] = newTally(l.options.Graphs)
		workers.Go(func() {
			l.work(ctx, index, senders[index], tallies[index])
		})
	}
	workers.Wait()
	return merged(tallies), closed(senders)
}

func closed(senders []sender) error {
	errs := make([]error, len(senders))
	for index := range senders {
		errs[index] = senders[index].close()
	}
	return errors.Join(errs...)
}

func (l *load) work(ctx context.Context, worker int, to sender, counts *tally) {
	var body []byte
	for ctx.Err() == nil {
		serial := l.issued.Add(1) - 1
		due, ok := l.due(ctx, serial)
		if !ok {
			return
		}
		graph := serial % uint64(len(l.templates))
		body = l.templates[graph].stamp(body, l.firstID+serial, l.clock.Now())
		l.record(counts, graph, l.deliver(ctx, worker, to, body, counts), due)
	}
}

func (l *load) record(counts *tally, graph uint64, ended ending, due time.Time) {
	switch ended {
	case endedAccepted:
		counts.accepted[graph]++
		l.observe(counts, due)
	case endedUnknown:
		counts.unknown[graph]++
	case endedRefused:
		counts.refused++
	}
}

func (l *load) observe(counts *tally, due time.Time) {
	finished := l.clock.Now()
	if l.inWindow(finished) {
		counts.measured++
	}
	if l.inWindow(due) {
		counts.latencies = append(counts.latencies, finished.Sub(due))
	}
}

func (l *load) inWindow(at time.Time) bool {
	return !at.Before(l.began.Add(l.options.Warmup)) && at.Before(l.ends())
}

func (l *load) ends() time.Time {
	return l.began.Add(l.options.Duration)
}

func (l *load) due(ctx context.Context, serial uint64) (time.Time, bool) {
	now := l.clock.Now()
	if !now.Before(l.ends()) {
		return now, false
	}
	if l.options.Rate == 0 {
		return now, true
	}
	due := l.scheduled(float64(serial))
	return due, due.Before(l.ends()) && retry.Sleep(ctx, due.Sub(now)) == nil
}

func (l *load) scheduled(serial float64) time.Time {
	return l.began.Add(time.Duration(serial / l.options.Rate * float64(time.Second)))
}

func (l *load) unsent(sent int) int {
	if l.options.Rate == 0 {
		return 0
	}
	atMost := int(l.options.Rate*l.options.Duration.Seconds()) + 1
	planned := sort.Search(atMost, func(serial int) bool {
		return !l.scheduled(float64(serial)).Before(l.ends())
	})
	return planned - sent
}

func (l *load) deliver(ctx context.Context, worker int, to sender, body []byte, counts *tally) ending {
	began := l.clock.Now()
	backoff := firstBackoff
	for {
		answered := attempt(ctx, to, body)
		ended := counts.ending(answered)
		if ended != endedUnknown {
			return ended
		}
		wait := max(answered.after, l.spread(backoff, worker))
		if !l.waited(ctx, began, wait) {
			return endedUnknown
		}
		counts.retries++
		backoff = min(maxBackoff, time.Duration(float64(backoff)*backoffGrowth))
	}
}

func (l *load) waited(ctx context.Context, began time.Time, wait time.Duration) bool {
	return l.clock.Now().Sub(began)+wait <= giveUpAfter && retry.Sleep(ctx, wait) == nil
}

func (t *tally) ending(answered outcome) ending {
	if answered.accepted {
		t.rejected += answered.rejected
		return endedAccepted
	}
	t.answers[answered.code]++
	if answered.final {
		return endedRefused
	}
	return endedUnknown
}

func attempt(ctx context.Context, to sender, body []byte) outcome {
	limited, cancel := context.WithTimeout(ctx, answerWithin)
	defer cancel()
	return to.send(limited, body)
}

func (l *load) spread(backoff time.Duration, worker int) time.Duration {
	return backoff/2 + backoff*time.Duration(worker)/time.Duration(l.options.Workers)
}

func merged(tallies []*tally) *tally {
	total := newTally(len(tallies[0].accepted))
	for _, counts := range tallies {
		for graph, accepted := range counts.accepted {
			total.accepted[graph] += accepted
			total.unknown[graph] += counts.unknown[graph]
		}
		for code, answers := range counts.answers {
			total.answers[code] += answers
		}
		total.refused += counts.refused
		total.retries += counts.retries
		total.rejected += counts.rejected
		total.measured += counts.measured
		total.latencies = append(total.latencies, counts.latencies...)
	}
	slices.Sort(total.latencies)
	return total
}

func (l *load) result(total *tally) *result {
	requests, unknown := 0, 0
	for graph, accepted := range total.accepted {
		requests += accepted
		unknown += total.unknown[graph]
	}
	first := &l.templates[0]
	edges, matched := l.edges(total)
	return &result{
		StartedAtMs:      l.began.UnixMilli(),
		MeasuredFromMs:   l.began.Add(l.options.Warmup).UnixMilli(),
		MeasuredToMs:     l.ends().UnixMilli(),
		SpansPerRequest:  first.Spans,
		BytesPerRequest:  len(first.Wire),
		Requests:         requests,
		Unknown:          unknown,
		Refused:          total.refused,
		Retries:          total.retries,
		RejectedSpans:    total.rejected,
		Observed:         requests * first.Observed,
		UnknownObserved:  unknown * first.Observed,
		Matched:          matched,
		MeasuredRequests: total.measured,
		Unsent:           l.unsent(requests + unknown + total.refused),
		P50Ms:            percentile(total.latencies, p50),
		P99Ms:            percentile(total.latencies, p99),
		Answers:          total.answers,
		Edges:            edges,
	}
}

func (l *load) edges(total *tally) ([]expectedEdge, int) {
	var edges []expectedEdge
	matched := 0
	for graph := range l.templates {
		for named, calls := range l.templates[graph].Calls {
			matched += calls * total.accepted[graph]
			edges = append(edges, expectedEdge{
				edge:         named,
				Calls:        calls * total.accepted[graph],
				UnknownCalls: calls * total.unknown[graph],
			})
		}
	}
	edges = slices.DeleteFunc(edges, func(sent expectedEdge) bool {
		return sent.Calls+sent.UnknownCalls == 0
	})
	slices.SortFunc(edges, func(a, b expectedEdge) int {
		return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Target, b.Target))
	})
	return edges, matched
}

func percentile(sorted []time.Duration, share float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	at := min(len(sorted)-1, int(share*float64(len(sorted))))
	return float64(sorted[at]) / float64(time.Millisecond)
}
