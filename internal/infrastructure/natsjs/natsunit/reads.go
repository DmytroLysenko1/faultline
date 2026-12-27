package natsunit

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

type stateReads interface {
	Stream(ctx context.Context, partition uint16) (*tail.Reading, error)
}

type natsReads struct {
	js      jetstream.JetStream
	streams natsjs.Topology
	clock   timeSource
}

func (r *natsReads) Stream(ctx context.Context, partition uint16) (*tail.Reading, error) {
	return tail.Read(ctx, r.js, r.streams, partition, r.clock)
}
