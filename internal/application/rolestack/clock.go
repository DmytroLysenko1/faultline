package rolestack

import "time"

type timeSource interface {
	Now() time.Time
}
