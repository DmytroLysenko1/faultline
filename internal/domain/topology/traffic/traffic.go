package traffic

import (
	"cmp"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

var (
	ErrInvalidLimits = errors.New("invalid traffic limits")
	ErrNotDivisor    = errors.New("must divide")
)

const windowsDivide = time.Hour

const (
	FieldEarlyFirePeriod fielderr.Name = "traffic.EarlyFirePeriod"
	FieldMaxNodes        fielderr.Name = "traffic.MaxNodes"
	FieldMaxEdges        fielderr.Name = "traffic.MaxEdges"
	FieldMaxSeries       fielderr.Name = "traffic.MaxSeries"
)

const (
	MinServedWindowSize      = time.Second
	MaxServedWindowSize      = 5 * time.Minute
	MaxServedWatermarkDelay  = 5 * time.Minute
	MaxServedAllowedLateness = 10 * time.Minute
	MaxServedSlackWindows    = 16
	MinServedEarlyFirePeriod = 100 * time.Millisecond
	MaxServedNodes           = 20_000
	MaxServedEdges           = 100_000
	MaxServedSeries          = 1_000_000
)

type Limits struct {
	Windows         stream.Config
	EarlyFirePeriod time.Duration
	MaxNodes        int
	MaxEdges        int
	MaxSeries       int
	MaxPerService   int
	SketchEntries   int
	PairingTTL      time.Duration
}

type bounds struct {
	window     fielderr.Limit[time.Duration]
	delay      fielderr.Limit[time.Duration]
	lateness   fielderr.Limit[time.Duration]
	slack      fielderr.Limit[int]
	earlyFire  fielderr.Limit[time.Duration]
	nodes      fielderr.Limit[int]
	edges      fielderr.Limit[int]
	series     fielderr.Limit[int]
	perService fielderr.Limit[int]
	sketch     fielderr.Limit[int]
}

func servedBounds() *bounds {
	return &bounds{
		window:     fielderr.Durations(stream.FieldSize).Between(MinServedWindowSize, MaxServedWindowSize),
		delay:      fielderr.Durations(stream.FieldDelay).AtMost(MaxServedWatermarkDelay),
		lateness:   fielderr.Durations(stream.FieldAllowedLateness).AtMost(MaxServedAllowedLateness),
		slack:      fielderr.Counts(stream.FieldSlackWindows).AtMost(MaxServedSlackWindows),
		earlyFire:  fielderr.Durations(FieldEarlyFirePeriod).Between(MinServedEarlyFirePeriod, MaxServedWindowSize),
		nodes:      fielderr.Counts(FieldMaxNodes).AtMost(MaxServedNodes),
		edges:      fielderr.Counts(FieldMaxEdges).AtMost(MaxServedEdges),
		series:     fielderr.Counts(FieldMaxSeries).AtMost(MaxServedSeries),
		perService: fielderr.Counts(cardinality.FieldMaxPerService).AtMost(cardinality.MaxServedPerService),
		sketch:     fielderr.Counts(sketch.FieldMaxEntries).AtLeast(sketch.MinServedEntries),
	}
}

func (l *Limits) Validate() error {
	return l.validate(&bounds{})
}

func (l *Limits) ValidateServed() error {
	return l.validate(servedBounds())
}

func (l *Limits) validate(limits *bounds) error {
	return errors.Join(
		limits.window.Check(l.Windows.Size),
		limits.delay.Check(l.Windows.Delay),
		limits.lateness.Check(l.Windows.AllowedLateness),
		limits.slack.Check(l.Windows.SlackWindows),
		l.checkDivisor(),
		l.Windows.Validate(),
		cmp.Or(l.checkEarlyFirePositive(), limits.earlyFire.Check(l.EarlyFirePeriod), l.checkEarlyFireWithinWindow()),
		l.checkCapacities(limits),
		cmp.Or(sketch.ValidateBudget(l.SketchEntries), limits.sketch.Check(l.SketchEntries)),
	)
}

func (l *Limits) admit() error {
	if err := l.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	return nil
}

func (l *Limits) checkDivisor() error {
	if l.Windows.Size <= 0 || windowsDivide%l.Windows.Size == 0 {
		return nil
	}
	return &fielderr.Error{
		Field: stream.FieldSize,
		Err:   fmt.Errorf("%s %w %s without a remainder", l.Windows.Size, ErrNotDivisor, windowsDivide),
	}
}

func (l *Limits) checkEarlyFireWithinWindow() error {
	if l.EarlyFirePeriod <= l.Windows.Size {
		return nil
	}
	return &fielderr.Error{
		Field: FieldEarlyFirePeriod,
		Err:   fmt.Errorf("%s %w", l.EarlyFirePeriod, fielderr.ErrAbove),
		Bound: fielderr.Bound{
			Field: stream.FieldSize,
			Value: l.Windows.Size.String(),
		},
	}
}

func (l *Limits) checkEarlyFirePositive() error {
	if l.EarlyFirePeriod > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldEarlyFirePeriod,
		Err:   fmt.Errorf("%s %w", l.EarlyFirePeriod, fielderr.ErrNotPositive),
	}
}

func (l *Limits) checkCapacities(limits *bounds) error {
	nodes := cmp.Or(checkCapacity(FieldMaxNodes, l.MaxNodes), limits.nodes.Check(l.MaxNodes))
	edges := cmp.Or(checkCapacity(FieldMaxEdges, l.MaxEdges), limits.edges.Check(l.MaxEdges))
	series := cmp.Or(checkCapacity(FieldMaxSeries, l.MaxSeries), limits.series.Check(l.MaxSeries))
	if nodes != nil {
		return errors.Join(nodes, edges, series)
	}
	perService := cmp.Or(l.perService().Validate(l.MaxNodes), limits.perService.Check(l.MaxPerService))
	return errors.Join(edges, l.checkSubjects(), series, perService)
}

func (l *Limits) perService() cardinality.Limits {
	return cardinality.Limits{
		MaxPerService: l.MaxPerService,
	}
}

func checkCapacity(field fielderr.Name, capacity int) error {
	if capacity < 1 {
		return &fielderr.Error{
			Field: field,
			Err:   fmt.Errorf("%d %w", capacity, fielderr.ErrNotPositive),
		}
	}
	if capacity > stream.MaxCapacity {
		return &fielderr.Error{
			Field: field,
			Err:   fmt.Errorf("%d %w the engine capacity %d", capacity, fielderr.ErrAbove, stream.MaxCapacity),
		}
	}
	return nil
}

func (l *Limits) checkSubjects() error {
	if l.subjects() <= stream.MaxCapacity {
		return nil
	}
	return &fielderr.Error{
		Field: FieldMaxEdges,
		Err:   fmt.Errorf("%d %w the engine capacity %d left by", l.MaxEdges, fielderr.ErrAbove, stream.MaxCapacity),
		Bound: fielderr.Bound{
			Field: FieldMaxNodes,
			Value: strconv.Itoa(l.MaxNodes),
		},
	}
}

func (l *Limits) subjects() int {
	return l.MaxNodes + l.MaxEdges
}

func (l *Limits) subjectOptions() stream.Options {
	return stream.Options{
		Capacity: l.subjects(),
		Early:    true,
	}
}

func (l *Limits) operationOptions() stream.Options {
	return stream.Options{
		Capacity: l.MaxSeries,
	}
}

func (l *Limits) overflowOptions() stream.Options {
	return stream.Options{
		Capacity: l.subjects(),
	}
}

type Traffic struct {
	Continuity Continuity
	Uncovered  uint64
	limits     Limits
	watermark  *stream.Watermark
	arena      *sketch.Arena
	registry   *cardinality.Registry
	subjects   *stream.Windows[subjectKey, red.Cell]
	operations *stream.Windows[operationKey, red.Counts]
	overflow   *stream.Windows[subjectKey, red.Counts]
	windows    windowSink
	incomplete incompleteSink
	book       subjectBook
	views      views
	untimedAt  time.Time
	counters   counters
	recording  bool
	turn       uint64
}

func New(limits *Limits, windows windowSink, incomplete incompleteSink) (*Traffic, error) {
	if err := limits.admit(); err != nil {
		return nil, err
	}
	built := unfilled(limits, windows, incomplete)
	if err := built.buildState(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	if err := built.buildEngines(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	return built, nil
}

func unfilled(limits *Limits, windows windowSink, incomplete incompleteSink) *Traffic {
	if windows == nil {
		windows = unwatched{}
	}
	if incomplete == nil {
		incomplete = unwatched{}
	}
	return &Traffic{
		limits:     *limits,
		windows:    windows,
		incomplete: incomplete,
		book:       newSubjectBook(limits.MaxNodes, limits.MaxEdges),
		views:      newViews(limits.MaxNodes, limits.MaxEdges),
	}
}

func (t *Traffic) buildState() error {
	var err error
	if t.watermark, err = stream.NewWatermark(t.limits.Windows); err != nil {
		return fmt.Errorf("watermark: %w", err)
	}
	if t.arena, err = sketch.NewArena(t.limits.SketchEntries); err != nil {
		return fmt.Errorf("sketch arena: %w", err)
	}
	if t.registry, err = cardinality.NewRegistry(t.limits.perService(), t.limits.MaxNodes); err != nil {
		return fmt.Errorf("operation registry: %w", err)
	}
	return nil
}

func (t *Traffic) buildEngines() error {
	var err error
	cfg := t.limits.Windows
	if t.subjects, err = stream.New(cfg, t.limits.subjectOptions(), subjectSink{t}); err != nil {
		return fmt.Errorf("subject windows: %w", err)
	}
	if t.operations, err = stream.New(cfg, t.limits.operationOptions(), operationSink{t}); err != nil {
		return fmt.Errorf("operation windows: %w", err)
	}
	if t.overflow, err = stream.New(cfg, t.limits.overflowOptions(), overflowSink{t}); err != nil {
		return fmt.Errorf("overflow windows: %w", err)
	}
	return nil
}
