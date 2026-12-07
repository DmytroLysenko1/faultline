package traffic

import (
	"cmp"
	"errors"
	"fmt"
	"math"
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
	FieldWindowSize      fielderr.Name = "traffic.WindowSize"
	FieldWatermarkDelay  fielderr.Name = "traffic.WatermarkDelay"
	FieldAllowedLateness fielderr.Name = "traffic.AllowedLateness"
	FieldSlackWindows    fielderr.Name = "traffic.SlackWindows"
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

func structuralBounds() *bounds {
	return &bounds{
		window:     fielderr.Durations(FieldWindowSize, math.MinInt64, math.MaxInt64),
		delay:      fielderr.Durations(FieldWatermarkDelay, math.MinInt64, math.MaxInt64),
		lateness:   fielderr.Durations(FieldAllowedLateness, math.MinInt64, math.MaxInt64),
		slack:      fielderr.Counts(FieldSlackWindows, math.MinInt, math.MaxInt),
		earlyFire:  fielderr.Durations(FieldEarlyFirePeriod, math.MinInt64, math.MaxInt64),
		nodes:      fielderr.Counts(FieldMaxNodes, math.MinInt, math.MaxInt),
		edges:      fielderr.Counts(FieldMaxEdges, math.MinInt, math.MaxInt),
		series:     fielderr.Counts(FieldMaxSeries, math.MinInt, math.MaxInt),
		perService: fielderr.Counts(cardinality.FieldMaxPerService, math.MinInt, math.MaxInt),
		sketch:     fielderr.Counts(sketch.FieldMaxEntries, math.MinInt, math.MaxInt),
	}
}

func servedBounds() *bounds {
	return &bounds{
		window:     fielderr.Durations(FieldWindowSize, MinServedWindowSize, MaxServedWindowSize),
		delay:      fielderr.Durations(FieldWatermarkDelay, 0, MaxServedWatermarkDelay),
		lateness:   fielderr.Durations(FieldAllowedLateness, 0, MaxServedAllowedLateness),
		slack:      fielderr.Counts(FieldSlackWindows, 1, MaxServedSlackWindows),
		earlyFire:  fielderr.Durations(FieldEarlyFirePeriod, MinServedEarlyFirePeriod, MaxServedWindowSize),
		nodes:      fielderr.Counts(FieldMaxNodes, math.MinInt, MaxServedNodes),
		edges:      fielderr.Counts(FieldMaxEdges, math.MinInt, MaxServedEdges),
		series:     fielderr.Counts(FieldMaxSeries, math.MinInt, MaxServedSeries),
		perService: fielderr.Counts(cardinality.FieldMaxPerService, math.MinInt, cardinality.MaxServedPerService),
		sketch:     fielderr.Counts(sketch.FieldMaxEntries, sketch.MinServedEntries, math.MaxInt),
	}
}

func (l *Limits) Validate() error {
	return l.validate(structuralBounds())
}

func (l *Limits) ValidateServed() error {
	return l.validate(servedBounds())
}

func (l *Limits) validate(limits *bounds) error {
	window := l.checkWindows(limits)
	return errors.Join(
		window,
		l.checkEarlyFire(limits, window != nil),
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

func (l *Limits) checkWindows(limits *bounds) error {
	served := errors.Join(
		limits.window.Check(l.Windows.Size),
		limits.delay.Check(l.Windows.Delay),
		limits.lateness.Check(l.Windows.AllowedLateness),
		limits.slack.Check(l.Windows.SlackWindows),
	)
	if served != nil {
		return served
	}
	return l.checkWindow()
}

func (l *Limits) checkWindow() error {
	if l.Windows.Size > 0 && windowsDivide%l.Windows.Size != 0 {
		return &fielderr.Error{
			Field: FieldWindowSize,
			Err:   fmt.Errorf("%s %w %s without a remainder", l.Windows.Size, ErrNotDivisor, windowsDivide),
		}
	}
	if err := l.Windows.Validate(); err != nil {
		return &fielderr.Error{
			Field: FieldWindowSize,
			Err:   err,
		}
	}
	return nil
}

func (l *Limits) checkEarlyFire(limits *bounds, windowFailed bool) error {
	if err := l.checkEarlyFirePositive(); err != nil {
		return err
	}
	if err := limits.earlyFire.Check(l.EarlyFirePeriod); err != nil {
		return err
	}
	if windowFailed || l.EarlyFirePeriod <= l.Windows.Size {
		return nil
	}
	return &fielderr.Error{
		Field: FieldEarlyFirePeriod,
		Err:   fmt.Errorf("%s %w", l.EarlyFirePeriod, fielderr.ErrAbove),
		Bound: fielderr.Bound{
			Field: FieldWindowSize,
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
	if nodes != nil || edges != nil {
		return errors.Join(nodes, edges, series)
	}
	perService := cmp.Or(l.perService().Validate(l.MaxNodes), limits.perService.Check(l.MaxPerService))
	return errors.Join(l.checkSubjects(), series, perService)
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

type Traffic struct {
	limits     Limits
	watermark  *stream.Watermark
	arena      *sketch.Arena
	registry   *cardinality.Registry
	subjects   *stream.Windows[subjectKey, red.Cell]
	operations *stream.Windows[operationKey, red.Counts]
	overflow   *stream.Windows[subjectKey, red.Counts]
	sink       FinalSink
	book       subjectBook
	views      views
	untimedAt  time.Time
	counters   counters
	final      Final
}

func New(limits *Limits, sink FinalSink) (*Traffic, error) {
	if err := limits.admit(); err != nil {
		return nil, err
	}
	built := &Traffic{
		limits: *limits,
		sink:   sink,
		book:   newSubjectBook(limits.MaxNodes, limits.MaxEdges),
		views:  newViews(limits.MaxNodes, limits.MaxEdges),
	}
	if sink == nil {
		built.sink = discard{}
	}
	if err := built.buildState(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	if err := built.buildEngines(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLimits, err)
	}
	return built, nil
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
	cfg, subjects := t.limits.Windows, t.limits.subjects()
	if t.subjects, err = stream.New(cfg, stream.Options{
		Capacity: subjects,
		Early:    true,
	}, subjectSink{t}); err != nil {
		return fmt.Errorf("subject windows: %w", err)
	}
	if t.operations, err = stream.New(cfg, stream.Options{
		Capacity: t.limits.MaxSeries,
	}, operationSink{t}); err != nil {
		return fmt.Errorf("operation windows: %w", err)
	}
	if t.overflow, err = stream.New(cfg, stream.Options{
		Capacity: subjects,
	}, overflowSink{t}); err != nil {
		return fmt.Errorf("overflow windows: %w", err)
	}
	return nil
}
