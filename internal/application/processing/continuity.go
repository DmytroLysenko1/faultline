package processing

func (p *Pipeline) ContinueFrom(resumed *Resumed) {
	p.checkpoints.through.Sequence = resumed.Through
	p.builder.Continue(resumed.Continuity)
}

func (p *Pipeline) follow(next Delivery) {
	received, known := next.Batch(), p.builder.Continuous()
	if !known && received.Heartbeat {
		return
	}
	if !known || next.Position().Sequence != p.checkpoints.through.Next().Sequence {
		p.builder.RestartAt(received.ReceivedAt)
		return
	}
	if !received.Heartbeat {
		p.builder.HeardAt(received.ReceivedAt)
	}
}
