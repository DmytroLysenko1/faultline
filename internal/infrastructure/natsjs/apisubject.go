package natsjs

type APIPrefix string

type StreamOp string

const LocalAPIPrefix APIPrefix = "$JS.API."

const (
	StreamDelete         StreamOp = "DELETE"
	StreamPurge          StreamOp = "PURGE"
	StreamUpdate         StreamOp = "UPDATE"
	StreamCreate         StreamOp = "CREATE"
	StreamRestore        StreamOp = "RESTORE"
	StreamMsgDelete      StreamOp = "MSG.DELETE"
	StreamPeerRemove     StreamOp = "PEER.REMOVE"
	StreamPeerEvacuate   StreamOp = "PEER.EVACUATE"
	StreamLeaderStepdown StreamOp = "LEADER.STEPDOWN"
	StreamCancelMove     StreamOp = "CANCEL_MOVE"
	streamInfo           StreamOp = "INFO"
	streamMsgGet         StreamOp = "MSG.GET"
)

const (
	apiInfo                  = "INFO"
	streamSection            = "STREAM."
	consumerDeleteSection    = "CONSUMER.DELETE."
	accountSection           = "ACCOUNT."
	accountMoveSection       = accountSection + streamSection + "MOVE."
	accountCancelMoveSection = accountSection + streamSection + string(StreamCancelMove) + subjectSeparator
)

func (p APIPrefix) Subject(tail string) string {
	return string(p) + tail
}

func (p APIPrefix) All() string {
	return p.Subject(allSubjects)
}

func (p APIPrefix) Info() string {
	return p.Subject(apiInfo)
}

func (p APIPrefix) Stream(op StreamOp, stream string) string {
	return p.Subject(streamSection + string(op) + subjectSeparator + stream)
}

func (p APIPrefix) StreamInfo(stream string) string {
	return p.Stream(streamInfo, stream)
}

func (p APIPrefix) MsgGet(stream string) string {
	return p.Stream(streamMsgGet, stream)
}

func (p APIPrefix) consumerDelete(stream, consumer string) string {
	return p.Subject(consumerDeleteSection + stream + subjectSeparator + consumer)
}

func (p APIPrefix) anyConsumerDelete() string {
	return p.Subject(consumerDeleteSection + allSubjects)
}

func (p APIPrefix) AnyAccount() string {
	return p.Subject(accountSection + allSubjects)
}

func (p APIPrefix) accountMove(account, stream string) string {
	return p.Subject(accountMoveSection + account + subjectSeparator + stream)
}

func (p APIPrefix) accountCancelMove(account, stream string) string {
	return p.Subject(accountCancelMoveSection + account + subjectSeparator + stream)
}
