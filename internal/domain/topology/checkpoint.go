package topology

import (
	"cmp"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"strings"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	CheckpointVersion     uint32 = 2
	oldestReadableVersion uint32 = 1
)

var (
	ErrCheckpointIncompatible = errors.New("checkpoint is incompatible with the current limits")
	ErrCheckpointNewer        = errors.New("checkpoint was written by a newer image")
	ErrCheckpointCorrupt      = checkpoint.ErrCorrupt
)

const (
	sectionLimits  checkpoint.Tag = 1
	sectionBuilder checkpoint.Tag = 2
	sectionMatcher checkpoint.Tag = 3
	sectionGraph   checkpoint.Tag = 4
	sectionTraffic checkpoint.Tag = 5

	maxLimit = 1 << 30

	changeSeparator = ", "
)

func CheckpointSections() []checkpoint.Tag {
	return []checkpoint.Tag{sectionLimits, sectionBuilder, sectionMatcher, sectionGraph, sectionTraffic}
}

func (b *Builder) WriteCheckpoint(out io.Writer) error {
	w := checkpoint.NewWriter(out, CheckpointVersion)
	section(w, sectionLimits, b.limits.write)
	section(w, sectionBuilder, b.published.write)
	section(w, sectionMatcher, b.Matcher.WriteCheckpoint)
	section(w, sectionGraph, b.Graph.WriteCheckpoint)
	section(w, sectionTraffic, b.Traffic.WriteCheckpoint)
	return w.Err()
}

func section(w *checkpoint.Writer, tag checkpoint.Tag, write func(*checkpoint.Writer)) {
	w.Begin(tag)
	write(w)
	w.End()
}

func RestoreBuilder(limits *Limits, in io.Reader, kept Continuity, options ...Option) (*Builder, error) {
	r := checkpoint.NewReader(in)
	saved, err := compatible(limits, r)
	if err != nil {
		return nil, err
	}
	restored := unfilled(limits, options)
	if err := restored.restore(r); err != nil {
		return nil, err
	}
	if err := restored.resume(kept, saved); err != nil {
		return nil, err
	}
	return restored, nil
}

func compatible(limits *Limits, r *checkpoint.Reader) (*Limits, error) {
	if err := checkVersion(r.Version()); err != nil && r.Err() == nil {
		return nil, err
	}
	r.Begin(sectionLimits)
	saved := new(readLimits(r))
	r.End()
	if err := r.Err(); err != nil {
		return nil, err
	}
	return saved, limits.accepts(saved)
}

func checkVersion(version uint32) error {
	if version > CheckpointVersion {
		return fmt.Errorf("%w: %w", ErrCheckpointNewer, unreadable(version))
	}
	if version < oldestReadableVersion {
		return unreadable(version)
	}
	return nil
}

func unreadable(version uint32) error {
	return fmt.Errorf("%w: version %d, want %d to %d", ErrCheckpointIncompatible, version,
		oldestReadableVersion, CheckpointVersion)
}

func (b *Builder) restore(r *checkpoint.Reader) error {
	for _, saved := range []savedSection{
		{
			tag:  sectionBuilder,
			read: b.restorePublished,
		},
		{
			tag:  sectionMatcher,
			read: b.restoreMatcher,
		},
		{
			tag:  sectionGraph,
			read: b.restoreGraph,
		},
		{
			tag:  sectionTraffic,
			read: b.restoreTraffic,
		},
	} {
		if err := saved.restore(r); err != nil {
			return err
		}
	}
	return r.Finish()
}

type savedSection struct {
	tag  checkpoint.Tag
	read func(r *checkpoint.Reader) error
}

func (s savedSection) restore(r *checkpoint.Reader) error {
	r.Begin(s.tag)
	if err := s.read(r); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	r.End()
	return nil
}

func (b *Builder) restorePublished(r *checkpoint.Reader) error {
	b.published = readPublished(r)
	return nil
}

func (b *Builder) restoreMatcher(r *checkpoint.Reader) error {
	pairing, err := matcher.Restore(b.limits.matcherLimits(), b.lose, r)
	b.Matcher = pairing
	return err
}

func (b *Builder) restoreGraph(r *checkpoint.Reader) error {
	services, err := graph.Restore(b.limits.graphLimits(), r)
	b.Graph = services
	return err
}

func (b *Builder) restoreTraffic(r *checkpoint.Reader) error {
	restored, err := traffic.Restore(b.limits.TrafficLimits(), b.windows, b.incomplete, subjectsOf(b.Graph), r)
	b.Traffic = restored
	return err
}

func subjectsOf(services *graph.Graph) *traffic.Subjects {
	return &traffic.Subjects{
		Nodes: lo.Map(services.NodesByHandle(), func(node *graph.Node, _ int) resource.ServiceRef {
			return node.Service
		}),
		Edges: lo.Map(services.EdgesByHandle(), func(edge *graph.Edge, _ int) traffic.EdgeSubject {
			return traffic.EdgeSubject{
				Caller: edge.Caller,
				Callee: edge.Callee,
			}
		}),
	}
}

func (l *Limits) Hash() uint64 {
	hash := fnv.New64a()
	w := checkpoint.NewWriter(hash, CheckpointVersion)
	section(w, sectionLimits, l.write)
	return hash.Sum64()
}

func (l *Limits) write(w *checkpoint.Writer) {
	w.Duration(l.PairingTTL)
	w.Duration(l.TombstoneTTL)
	w.Duration(l.EarlyFirePeriod)
	w.Duration(l.Windows.Size)
	w.Duration(l.Windows.Delay)
	w.Duration(l.Windows.AllowedLateness)
	w.Count(l.Windows.SlackWindows)
	for _, limit := range l.named() {
		w.Count(*limit.capacity)
	}
}

func readLimits(r *checkpoint.Reader) Limits {
	saved := Limits{
		PairingTTL:      r.Duration(),
		TombstoneTTL:    r.Duration(),
		EarlyFirePeriod: r.Duration(),
		Windows: stream.Config{
			Size:            r.Duration(),
			Delay:           r.Duration(),
			AllowedLateness: r.Duration(),
			SlackWindows:    r.Count(maxLimit),
		},
	}
	for _, limit := range saved.named() {
		*limit.capacity = r.Count(maxLimit)
	}
	return saved
}

type namedCapacity struct {
	field    fielderr.Name
	capacity *int
}

func (l *Limits) named() []namedCapacity {
	return []namedCapacity{
		{matcher.FieldMaxPending, &l.MaxPending},
		{tombstone.FieldMaxTombstones, &l.MaxTombstones},
		{traffic.FieldMaxNodes, &l.MaxNodes},
		{traffic.FieldMaxEdges, &l.MaxEdges},
		{traffic.FieldMaxSeries, &l.MaxSeries},
		{cardinality.FieldMaxPerService, &l.MaxOperationsPerService},
		{sketch.FieldMaxEntries, &l.SketchEntries},
	}
}

type LimitChange struct {
	Field fielderr.Name
	Now   string
	Saved string
	Exact bool
}

func (c LimitChange) String() string {
	return fmt.Sprintf("%s is %s, the checkpoint has %s", c.Field, c.Now, c.Saved)
}

type LimitsError struct {
	Changes []LimitChange
}

func (e *LimitsError) Error() string {
	changes := make([]string, 0, len(e.Changes))
	for _, change := range e.Changes {
		changes = append(changes, change.String())
	}
	return ErrCheckpointIncompatible.Error() + ": " + strings.Join(changes, changeSeparator)
}

func (*LimitsError) Unwrap() error {
	return ErrCheckpointIncompatible
}

type limitChanges []LimitChange

func (c *limitChanges) exact[T comparable](field fielderr.Name, now, saved T) {
	if now != saved {
		c.add(field, now, saved, true)
	}
}

func (c *limitChanges) atLeast[T cmp.Ordered](field fielderr.Name, now, saved T) {
	if now < saved {
		c.add(field, now, saved, false)
	}
}

func (c *limitChanges) add(field fielderr.Name, now, saved any, exact bool) {
	*c = append(*c, LimitChange{
		Field: field,
		Now:   fmt.Sprint(now),
		Saved: fmt.Sprint(saved),
		Exact: exact,
	})
}

func (l *Limits) accepts(saved *Limits) error {
	var changes limitChanges
	changes.exact(stream.FieldSize, l.Windows.Size, saved.Windows.Size)
	changes.exact(stream.FieldDelay, l.Windows.Delay, saved.Windows.Delay)
	changes.exact(stream.FieldAllowedLateness, l.Windows.AllowedLateness, saved.Windows.AllowedLateness)
	changes.exact(stream.FieldSlackWindows, l.Windows.SlackWindows, saved.Windows.SlackWindows)
	changes.atLeast(matcher.FieldTTL, l.PairingTTL, saved.PairingTTL)
	changes.atLeast(matcher.FieldTombstoneTTL, l.TombstoneTTL, saved.TombstoneTTL)
	previous := saved.named()
	for i, current := range l.named() {
		changes.atLeast(current.field, *current.capacity, *previous[i].capacity)
	}
	if len(changes) == 0 {
		return nil
	}
	return &LimitsError{
		Changes: changes,
	}
}

func (p published) write(w *checkpoint.Writer) {
	w.Uint(p.revision)
	w.Time(p.generatedAt)
	w.Count(p.nodes)
	w.Count(p.edges)
}

func readPublished(r *checkpoint.Reader) published {
	return published{
		revision:    r.Uint(),
		generatedAt: r.Time(),
		nodes:       r.Count(maxLimit),
		edges:       r.Count(maxLimit),
	}
}
