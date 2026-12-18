package caller

import (
	"errors"

	"example.com/wrapverb/store"
)

type Outcome string

const (
	Absent  Outcome = "absent"
	Present Outcome = "present"
	Clash   Outcome = "clash"
	Broken  Outcome = "broken"
)

func Classify(s store.Store, key string) Outcome {
	if errors.Is(s.PrintsWithV(key), store.ErrMissing) {
		return Absent
	}
	if errors.Is(s.CopiesText(key), store.ErrMissing) {
		return Absent
	}
	if _, ok := errors.AsType[*store.ConflictError](s.LosesTheType(key)); ok {
		return Clash
	}
	if errors.Is(s.Wraps(key), store.ErrMissing) {
		return Absent
	}
	err := s.KeepsOneWithW(key)
	if errors.Is(err, store.ErrMissing) {
		return Absent
	}
	if s.Unchecked(key) != nil {
		return Broken
	}
	if errors.Is(s.LosesWhatNobodyChecks(key), store.ErrClosed) {
		return Broken
	}
	return Present
}

type finder interface {
	PrintsBehindAPort(key string) error
}

func Absence(source finder, key string) bool {
	return errors.Is(source.PrintsBehindAPort(key), store.ErrMissing)
}
