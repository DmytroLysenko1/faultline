package processing

func (p *Pipeline) ContinueFrom(resumed *Resumed) {
	p.checkpoints.through = resumed.Staked.After
	p.builder.Continue(resumed.Continuity)
}

func (p *Pipeline) follow(next Delivery) {
	adjacent := next.Position().Sequence == p.checkpoints.through.Next().Sequence
	p.builder.Follow(next.Batch(), adjacent)
}
