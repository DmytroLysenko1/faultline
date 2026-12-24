package clock

import "github.com/DmytroLysenko1/faultline/pkg/checkpoint"

const FirstObservedVersion uint32 = 2

func (c *Monotonic) WriteCheckpoint(w *checkpoint.Writer) {
	w.Bool(c.Started)
	w.Time(c.Epoch)
	w.Duration(c.Elapsed)
	w.Time(c.BehindFrom)
}

func Restore(r *checkpoint.Reader) Monotonic {
	restored := Monotonic{
		Started: r.Bool(),
		Epoch:   r.Time(),
		Elapsed: r.Duration(),
	}
	if r.Version() >= FirstObservedVersion {
		restored.BehindFrom = r.Time()
	}
	if !restored.valid() {
		r.Fail("clock is not monotonic")
	}
	return restored
}

func (c *Monotonic) valid() bool {
	if !c.Started {
		return *c == Monotonic{}
	}
	return c.Elapsed >= 0 && (c.BehindFrom.IsZero() || c.BehindFrom.Before(c.Now().Add(-LongestStep)))
}
