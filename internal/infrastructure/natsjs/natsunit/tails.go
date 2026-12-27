package natsunit

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	layerTails      = "tails"
	componentTails  = "tails"
	tailsStopBudget = 100 * time.Millisecond
	readsPerVisit   = 3
	readBudget      = rolestack.RefreshAhead / readsPerVisit
	sweepBudget     = rolestack.ReportInterval - readBudget
	askBudget       = sweepBudget - readBudget
	waitingAsks     = 1
)

var (
	ErrFollowMismatch = errors.New("tails follow the journal in every role with a partition and in no other")
	errJournalUnread  = errors.New("no journal reading to compare the position with")
)

type TailConfig struct {
	Streams natsjs.Topology
	Clock   timeSource
	Follow  func(reading *tail.Reading) error
}

func (c *TailConfig) dutiesOf(role string) (rights.Duties, error) {
	duties, err := rights.RoleDuties(role)
	if err != nil {
		return rights.Duties{}, err
	}
	if duties.HoldsPartition != (c.Follow != nil) {
		return rights.Duties{}, ErrFollowMismatch
	}
	return duties, nil
}

type watchedPartition struct {
	partition uint16
	label     string
	published atomic.Pointer[observed]
}

type tails struct {
	source     *Conns
	config     TailConfig
	duties     rights.Duties
	partitions []*watchedPartition
	reads      stateReads
	started    time.Time
	next       int
	due        chan struct{}
	cancel     context.CancelFunc
	sup        rolestack.Supervisor
}

func TailLayer(conns *Conns, config *TailConfig) (rolestack.Layer, error) {
	duties, err := config.dutiesOf(conns.role)
	if err != nil {
		return rolestack.Layer{}, err
	}
	return newTails(conns, config, duties).layer(), nil
}

func newTails(conns *Conns, config *TailConfig, duties rights.Duties) *tails {
	created := &tails{
		source: conns,
		config: *config,
		duties: duties,
		due:    make(chan struct{}, waitingAsks),
	}
	for partition := range config.Streams.Partitions {
		created.partitions = append(created.partitions, watchedAt(uint16(partition)))
	}
	return created
}

func watchedAt(partition uint16) *watchedPartition {
	watched := &watchedPartition{
		partition: partition,
		label:     natsjs.PartitionLabel(partition),
	}
	watched.published.Store(unobserved())
	return watched
}

func (w *tails) layer() rolestack.Layer {
	return rolestack.Layer{
		Name:        layerTails,
		Unit:        w,
		Components:  []string{componentTails},
		StopBudget:  tailsStopBudget,
		Alerts:      w.alerts(),
		Refresh:     w.refresh,
		Sample:      w.sample,
		StatsGroups: w.statsGroups,
	}
}

func (w *tails) alerts() []selfalert.Rule {
	rules := selfalert.ReadRules(tail.FreshFor)
	if w.duties.WritesJournal {
		return append(rules, selfalert.StreamRules()...)
	}
	return rules
}

func (w *tails) Start(ctx context.Context, sup rolestack.Supervisor) error {
	js, err := w.source.Conn().ControlJetStream()
	if err != nil {
		return err
	}
	w.watch(ctx, sup, w.readsThrough(js))
	return nil
}

func (w *tails) readsThrough(js jetstream.JetStream) *natsReads {
	return &natsReads{
		js:      js,
		streams: w.config.Streams,
		clock:   w.config.Clock,
	}
}

func (w *tails) watch(ctx context.Context, sup rolestack.Supervisor, reads stateReads) {
	watching, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w.reads, w.cancel, w.sup, w.started = reads, cancel, sup, w.config.Clock.Now()
	sup.Spawn(componentTails, func() error {
		w.run(watching)
		return nil
	})
}

func (w *tails) Stop(ctx context.Context) error {
	if w.cancel == nil {
		return nil
	}
	w.cancel()
	return ctxtime.AwaitExit(ctx, w.sup, componentTails)
}

func (w *tails) run(ctx context.Context) {
	for {
		w.sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-w.due:
		}
	}
}

func (w *tails) refresh() {
	select {
	case w.due <- struct{}{}:
	default:
	}
}

func (w *tails) sweep(ctx context.Context) {
	asking, cancel := context.WithTimeout(ctx, askBudget)
	defer cancel()
	for range w.partitions {
		if asking.Err() != nil {
			return
		}
		current := w.partitions[w.next]
		w.next = (w.next + 1) % len(w.partitions)
		w.visit(ctx, current)
	}
}

func (w *tails) visit(ctx context.Context, current *watchedPartition) {
	asked := w.config.Clock.Now()
	reading, err := w.read(ctx, current.partition)
	if err != nil && ctx.Err() != nil {
		return
	}
	if answeredDespite(err) {
		w.source.answered(asked)
	}
	next := current.published.Load().after(asked, reading, err)
	if w.duties.HoldsPartition {
		next.position = next.position.after(asked, w.follow(next))
	}
	current.published.Store(next)
}

func (w *tails) read(ctx context.Context, partition uint16) (*tail.Reading, error) {
	attempt, cancel := context.WithTimeout(ctx, readBudget)
	defer cancel()
	return w.reads.Stream(attempt, partition)
}

func (w *tails) follow(next *observed) error {
	if !next.stream.usable() {
		return errJournalUnread
	}
	return w.config.Follow(next.reading)
}

func (p *watchedPartition) streamAttrs(now time.Time) []slog.Attr {
	return slices.Insert(p.published.Load().streamAttrs(now), 0, slog.String("partition", p.label))
}

func (w *tails) sample(_ context.Context, sample *selfalert.Sample) {
	sample.Reads = w.unread(sample.Now)
	if w.duties.WritesJournal {
		sample.Stream = w.fills(sample.Now)
	}
}

func (w *tails) unread(now time.Time) *selfalert.Reads {
	reads := &selfalert.Reads{}
	for _, current := range w.partitions {
		found := current.published.Load()
		silences := []selfalert.Measure{
			w.silence(now, current.label, sourceStream, found.stream),
		}
		if w.duties.HoldsPartition {
			silences = append(silences, w.silence(now, current.label, sourcePosition, found.position))
		}
		reads.Unread = append(reads.Unread, silences[selfalert.Worst(silences)])
	}
	return reads
}

func (w *tails) silence(now time.Time, partition string, source stateSource, last answer) selfalert.Measure {
	return last.unread(now, w.started).Of(last.label(partition, source))
}

func (w *tails) fills(now time.Time) *selfalert.Stream {
	stream := &selfalert.Stream{}
	for _, current := range w.partitions {
		stream.Fills = append(stream.Fills, current.published.Load().fill(now).Of(current.label))
	}
	return stream
}

func (w *tails) statsGroups(context.Context) []slog.Attr {
	if !w.duties.WritesJournal {
		return nil
	}
	now := w.config.Clock.Now()
	return []slog.Attr{
		{
			Key:   string(sourceStream),
			Value: slog.GroupValue(w.fullest(now).streamAttrs(now)...),
		},
	}
}

func (w *tails) fullest(now time.Time) *watchedPartition {
	return w.partitions[selfalert.Worst(w.fills(now).Fills)]
}
