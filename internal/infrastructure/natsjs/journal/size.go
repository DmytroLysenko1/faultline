package journal

import (
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

func MaxMessageBytes() int64 {
	return natsjs.PayloadNeed()
}
