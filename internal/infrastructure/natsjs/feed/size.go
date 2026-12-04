package feed

import (
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

func DeadLetterBytes() int64 {
	return natsjs.PayloadNeed()
}
