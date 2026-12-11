package natsjs

type StreamOp string

const (
	OpPurge  StreamOp = "purge"
	OpDelete StreamOp = "delete"
	OpUpdate StreamOp = "update"
)

type guardSet struct {
	streams map[StreamOp]bool
}

func guards() guardSet {
	return guardSet{streams: map[StreamOp]bool{OpPurge: true, OpDelete: true, OpUpdate: true}}
}

func Guarded(op StreamOp) bool {
	return guards().streams[op]
}
