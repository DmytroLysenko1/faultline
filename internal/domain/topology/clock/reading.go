package clock

import (
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

type Reading uint32

func (r Reading) Within(mark Reading, window time.Duration) bool {
	return time.Duration(r-mark)*time.Second <= window
}

func (r Reading) WriteCheckpoint(w *checkpoint.Writer) {
	w.Uint(uint64(r))
}

func ReadReading(r *checkpoint.Reader, latest Reading) Reading {
	if r.Version() < FirstObservedVersion {
		return 0
	}
	return Reading(r.Uint32(uint32(latest)))
}
