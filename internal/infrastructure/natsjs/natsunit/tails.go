package natsunit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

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
	sweepBudget     = tail.SweepInterval - tail.ReadBudget
	askBudget       = sweepBudget - tail.ReadBudget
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

func (c *TailConfig) validate(role string) error {
	if !slices.Contains(rights.Roles(), role) {
		return fmt.Errorf("%w %q", rights.ErrUnknownRole, role)
	}
	if holdsPartition(role) != (c.Follow != nil) {
		return ErrFollowMismatch
	}
	return nil
}

func holdsPartition(role string) bool {
	return role != rights.IngesterName
}

func writesJournal(role string) bool {
	return role != rights.ProcessorName
}

type watchedPartition struct {
	partition uint16
	label     string
	published atomic.Pointer[observed]
}

type tails struct {
	source     *Conns
	config     TailConfig
	partitions []*watchedPartition
	reads      stateReads
	started    time.Time
	next       int
	due        chan struct{}
	cancel     context.CancelFunc
	sup        rolestack.Supervisor
}

func TailLayer(conns *Conns, config *TailConfig) (rolestack.Layer, error) {
	if err := config.validate(conns.role); err != nil {
		return rolestack.Layer{}, err
	}
	return newTails(conns, config).layer(), nil
}

func newTails(conns *Conns, config *TailConfig) *tails {
	created := &tails{
		source: conns,
		config: *config,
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
	if writesJournal(w.source.role) {
		return append(rules, selfalert.StreamRules()...)
	}
	return rules
}

func (w *tails) Start(ctx context.Context, sup rolestack.Supervisor) error {
	js, err := w.source.Conn().ControlJetStream()
	if err != nil {
		return err
	}
	w.watch(ctx, sup, &natsReads{
		js:      js,
		streams: w.config.Streams,
		clock:   w.config.Clock,
	})
	return nil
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
	before := current.published.Load()
	asked := w.config.Clock.Now()
	reading, err := w.read(ctx, current.partition)
	next := &observed{
		reading: before.reading,
		stream:  before.stream.after(asked, err),
	}
	if answeredDespite(err) {
		w.source.answered(asked)
	}
	if err == nil {
		next.reading = reading
	}
	if holdsPartition(w.source.role) {
		next.position = before.position.after(asked, w.follow(next))
	}
	current.published.Store(next)
}

func (w *tails) read(ctx context.Context, partition uint16) (*tail.Reading, error) {
	attempt, cancel := context.WithTimeout(ctx, tail.ReadBudget)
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
	if writesJournal(w.source.role) {
		sample.Stream = w.fills(sample.Now)
	}
}

func (w *tails) unread(now time.Time) *selfalert.Reads {
	reads := &selfalert.Reads{}
	for _, current := range w.partitions {
		found := current.published.Load()
		reads.Unread = append(reads.Unread, w.silence(now, current.label, sourceStream, found.stream))
		if holdsPartition(w.source.role) {
			reads.Unread = append(reads.Unread, w.silence(now, current.label, sourcePosition, found.position))
		}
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
	if !writesJournal(w.source.role) {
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
	return slices.MaxFunc(w.partitions, func(one, other *watchedPartition) int {
		return cmp.Compare(one.published.Load().fill(now).AtLeast, other.published.Load().fill(now).AtLeast)
	})
}
