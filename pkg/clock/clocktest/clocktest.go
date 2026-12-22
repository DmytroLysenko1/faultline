package clocktest

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

type Fixed struct {
	At time.Time
}

func (c Fixed) Now() time.Time {
	return c.At
}

type Ticking struct {
	At   time.Time
	Step time.Duration
}

func (c *Ticking) Now() time.Time {
	c.At = c.At.Add(c.Step)
	return c.At
}

type Stepping struct {
	At   time.Time
	Step time.Duration
}

func (c *Stepping) Now() time.Time {
	return c.At
}

func (c *Stepping) Advance() {
	c.At = c.At.Add(c.Step)
}

type Manual struct {
	mutex sync.Mutex
	at    time.Time
}

func NewManual(at time.Time) *Manual {
	return &Manual{
		at: at,
	}
}

func (c *Manual) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.at
}

func (c *Manual) Set(at time.Time) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.at = at
}

func (c *Manual) Advance(by time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.at = c.at.Add(by)
}

type Hooked struct {
	*Manual

	AfterRead func()
}

func (c *Hooked) Now() time.Time {
	read := c.Manual.Now()
	if c.AfterRead != nil {
		c.AfterRead()
	}
	return read
}

type Shifted struct {
	Step   time.Duration
	offset atomic.Int64
}

func (c *Shifted) Now() time.Time {
	return clock.System{}.Now().Add(time.Duration(c.offset.Add(int64(c.Step))))
}

func (c *Shifted) Shift(by time.Duration) {
	c.offset.Store(int64(by))
}
