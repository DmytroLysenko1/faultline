package rolestack

import "time"

type Clock interface {
	Now() time.Time
}
