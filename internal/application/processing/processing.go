package processing

import "errors"

var (
	ErrFeedClosed     = errors.New("span feed closed")
	ErrAlreadyStarted = errors.New("pipeline already started")
)

type Position struct {
	Partition uint16
	Sequence  uint64
}

func (p Position) Next() Position {
	return Position{
		Partition: p.Partition,
		Sequence:  p.Sequence + 1,
	}
}
