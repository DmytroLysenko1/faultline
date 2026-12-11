package tokens

import "example.com/faultline/natsjs"

func commandGuardedOps() map[natsjs.StreamOp]bool {
	return map[natsjs.StreamOp]bool{natsjs.OpPurge: true, natsjs.OpDelete: true, natsjs.OpUpdate: true}
}

func Guarded(op natsjs.StreamOp) bool {
	return commandGuardedOps()[op]
}
