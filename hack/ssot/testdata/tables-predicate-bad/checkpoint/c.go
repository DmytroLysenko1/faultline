package checkpoint

import (
	"slices"

	"example.com/faultline/natsjs"
)

func chunkRetryable(reason natsjs.Reason) bool {
	return slices.Contains([]natsjs.Reason{
		natsjs.ReasonNoResponders,
		natsjs.ReasonDisconnected,
		natsjs.ReasonTimeout,
		natsjs.ReasonInProcess,
	}, reason)
}
