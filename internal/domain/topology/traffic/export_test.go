package traffic

import (
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type engine interface {
	Begin(mark stream.Mark, anchor time.Time)
	End()
}

func (t *Traffic) MoveOneEngine(name string, by time.Duration) {
	engines := map[string]engine{
		"subjects":   t.subjects,
		"operations": t.operations,
		"overflow":   t.overflow,
	}
	ahead := stream.Mark{
		Time:  t.watermark.Current.Time.Add(by),
		Known: true,
	}
	engines[name].Begin(ahead, ahead.Time)
	engines[name].End()
}
