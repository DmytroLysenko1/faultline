package checkpoint

import "example.com/c/natsjs"

func Retry(reason natsjs.Reason) bool {
	switch reason {
	case natsjs.ReasonNoResponders, natsjs.ReasonDisconnected, natsjs.ReasonTimeout:
		return true
	}
	return false
}
