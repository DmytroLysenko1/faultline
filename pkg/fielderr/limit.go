package fielderr

import (
	"fmt"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/size"
)

type Limit[T ~int | ~int64] struct {
	Field  Name
	Low    T
	High   T
	Format func(value T) string
	Kind   error
}

func (l Limit[T]) Check(value T) error {
	if value < l.Low {
		return l.refuse(value, ErrBelow, l.Low)
	}
	if value > l.High {
		return l.refuse(value, ErrAbove, l.High)
	}
	return nil
}

func (l Limit[T]) refuse(value T, reason error, bound T) error {
	return &Error{
		Field: l.Field,
		Err:   l.kind(fmt.Errorf("%s %w %s", l.Format(value), reason, l.Format(bound))),
	}
}

func (l Limit[T]) kind(err error) error {
	if l.Kind == nil {
		return err
	}
	return fmt.Errorf("%w: %w", l.Kind, err)
}

func Durations(field Name, low, high time.Duration) Limit[time.Duration] {
	return Limit[time.Duration]{
		Field:  field,
		Low:    low,
		High:   high,
		Format: time.Duration.String,
	}
}

func Counts(field Name, low, high int) Limit[int] {
	return Limit[int]{
		Field:  field,
		Low:    low,
		High:   high,
		Format: strconv.Itoa,
	}
}

func Sizes(field Name, low, high int64) Limit[int64] {
	return Limit[int64]{
		Field:  field,
		Low:    low,
		High:   high,
		Format: size.Format,
	}
}
