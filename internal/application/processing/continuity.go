package processing

import "github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"

func (p *Pipeline) ContinueFrom(resumed *Resumed) {
	p.checkpoints.through.Sequence = resumed.Through
	p.builder.Continue(resumed.Continuity)
}

func (p *Pipeline) follow(next Delivery) {
	received, known := next.Batch(), p.builder.Continuous()
	if known && next.Position().Sequence == p.checkpoints.through.Next().Sequence {
		p.heard(received)
		return
	}
	if known || !received.Heartbeat {
		p.builder.RestartAt(received.ReceivedAt)
	}
}

func (p *Pipeline) heard(received *batch.Batch) {
	if !received.Heartbeat {
		p.builder.HeardAt(received.ReceivedAt)
	}
}
