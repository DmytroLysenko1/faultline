package fielderr

import (
	"fmt"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/size"
)

type Limit[T ~int | ~int64] struct {
	Field  Name
	Low    *T
	High   *T
	Format func(value T) string
	Kind   error
}

func (l Limit[T]) AtLeast(low T) Limit[T] {
	l.Low = new(low)
	return l
}

func (l Limit[T]) AtMost(high T) Limit[T] {
	l.High = new(high)
	return l
}

func (l Limit[T]) Between(low, high T) Limit[T] {
	return l.AtLeast(low).AtMost(high)
}

func (l Limit[T]) Check(value T) error {
	if l.Low != nil && value < *l.Low {
		return l.refuse(value, ErrBelow, *l.Low)
	}
	if l.High != nil && value > *l.High {
		return l.refuse(value, ErrAbove, *l.High)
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

func Durations(field Name) Limit[time.Duration] {
	return Limit[time.Duration]{
		Field:  field,
		Format: time.Duration.String,
	}
}

func Counts(field Name) Limit[int] {
	return Limit[int]{
		Field:  field,
		Format: strconv.Itoa,
	}
}

func Sizes(field Name) Limit[int64] {
	return Limit[int64]{
		Field:  field,
		Format: size.Format,
	}
}
