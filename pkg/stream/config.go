package stream

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var ErrInvalidConfig = errors.New("invalid window config")

const (
	FieldSize            fielderr.Name = "stream.Size"
	FieldDelay           fielderr.Name = "stream.Delay"
	FieldAllowedLateness fielderr.Name = "stream.AllowedLateness"
	FieldSlackWindows    fielderr.Name = "stream.SlackWindows"
)

const maxSlots = 256

type Window struct {
	ID    int64
	Start time.Time
	End   time.Time
}

type Config struct {
	Size            time.Duration
	Delay           time.Duration
	AllowedLateness time.Duration
	SlackWindows    int
}

func (c Config) Validate() error {
	return fielderr.Independent(
		c.checkSize(),
		fielderr.Durations(FieldDelay).AtLeast(0).Within(ErrInvalidConfig).Check(c.Delay),
		fielderr.Durations(FieldAllowedLateness).AtLeast(0).Within(ErrInvalidConfig).Check(c.AllowedLateness),
		fielderr.Counts(FieldSlackWindows).Between(1, maxSlots).Within(ErrInvalidConfig).Check(c.SlackWindows),
		c.checkSpan(),
		c.checkHorizon(),
	)
}

func (c Config) checkSize() error {
	if c.Size > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldSize,
		Err:   fmt.Errorf("%s %w", c.Size, fielderr.ErrNotPositive),
		Kind:  ErrInvalidConfig,
	}
}

func (c Config) checkSpan() error {
	longest := math.MaxInt64 - c.Delay
	if c.AllowedLateness <= longest {
		return nil
	}
	return &fielderr.Error{
		Field: FieldAllowedLateness,
		Err:   fmt.Errorf("%s %w %s left by", c.AllowedLateness, fielderr.ErrAbove, longest),
		Bound: fielderr.Bound{
			Field: FieldDelay,
			Value: c.Delay.String(),
		},
		Kind: ErrInvalidConfig,
	}
}

func (c Config) checkHorizon() error {
	if c.Size <= 0 || c.fitsSlots() {
		return nil
	}
	return &fielderr.Error{
		Field: FieldSize,
		Err: fmt.Errorf("live windows of %s for delay %s, lateness %s and slack %d %w %d per series",
			c.Size, c.Delay, c.AllowedLateness, c.SlackWindows, fielderr.ErrAbove, maxSlots),
		Kind:   ErrInvalidConfig,
		Inputs: []fielderr.Name{FieldDelay, FieldAllowedLateness, FieldSlackWindows},
	}
}

func (c Config) fitsSlots() bool {
	return c.Delay/c.Size+c.AllowedLateness/c.Size < maxSlots && c.Slots() <= maxSlots
}

func (c Config) Slots() int {
	return windowsIn(c.Delay+c.AllowedLateness, c.Size) + 1 + c.SlackWindows
}

func (c Config) lateWindows() int {
	return windowsIn(c.AllowedLateness, c.Size)
}

func (c Config) WindowOf(t time.Time) Window {
	return c.window(c.windowID(t))
}

func (c Config) WatermarkAt(newest time.Time) time.Time {
	return newest.Add(-c.Delay)
}

func (c Config) OldestAccepted(mark time.Time) time.Time {
	return time.Unix(0, c.standingAt(mark).dropBelow)
}

func (c Config) FirstLive(mark time.Time) Window {
	return c.window(c.standingAt(mark).firstLive)
}

func (c Config) FirstPastHorizon(mark time.Time) Window {
	standing := c.standingAt(mark)
	return c.window(standing.horizonEnd(int64(c.Slots())))
}

func (c Config) standingAt(mark time.Time) batchState {
	nanos := int64Nanos()
	return c.batchAt(nanos.saturated(mark))
}

func (c Config) batchAt(nanos int64) batchState {
	size := int64(c.Size)
	dropBelow := nanos - int64(c.AllowedLateness)
	return batchState{
		known:     true,
		markNanos: nanos,
		dropBelow: dropBelow,
		openFrom:  floorDiv(nanos, size),
		firstLive: floorDiv(dropBelow, size),
	}
}

func (c Config) windowID(t time.Time) int64 {
	return floorDiv(t.UnixNano(), int64(c.Size))
}

func (c Config) window(id int64) Window {
	seconds, nanos := int64(c.Size/time.Second), int64(c.Size%time.Second)
	start := time.Unix(id*seconds, id*nanos)
	return Window{
		ID:    id,
		Start: start,
		End:   start.Add(c.Size),
	}
}

func windowsIn(span, size time.Duration) int {
	whole := int(span / size)
	if span%size != 0 {
		whole++
	}
	return whole
}

func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor != 0 && (value < 0) != (divisor < 0) {
		quotient--
	}
	return quotient
}

func floorMod(value, divisor int64) int64 {
	return value - floorDiv(value, divisor)*divisor
}
