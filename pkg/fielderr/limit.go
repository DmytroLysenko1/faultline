package fielderr

import (
	"fmt"
	"strconv"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/size"
)

type Limit[T ~int | ~int64] struct {
	Field     Name
	AboveZero bool
	Low       *T
	High      *T
	Format    func(value T) string
	Kind      error
}

func (l Limit[T]) Positive() Limit[T] {
	l.AboveZero = true
	return l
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

func (l Limit[T]) Within(kind error) Limit[T] {
	l.Kind = kind
	return l
}

func (l Limit[T]) Check(value T) error {
	if l.AboveZero && value <= 0 {
		return l.refuse(fmt.Errorf("%s %w", l.Format(value), ErrNotPositive))
	}
	return l.checkRange(value)
}

func (l Limit[T]) checkRange(value T) error {
	if l.Low != nil && value < *l.Low {
		return l.refuse(fmt.Errorf("%s %w %s", l.Format(value), ErrBelow, l.Format(*l.Low)))
	}
	if l.High != nil && value > *l.High {
		return l.refuse(fmt.Errorf("%s %w %s", l.Format(value), ErrAbove, l.Format(*l.High)))
	}
	return nil
}

func (l Limit[T]) refuse(err error) error {
	return &Error{
		Field: l.Field,
		Err:   err,
		Kind:  l.Kind,
	}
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
