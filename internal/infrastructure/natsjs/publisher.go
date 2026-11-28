package natsjs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var errForeignAck = errors.New("publish acknowledged by another stream")

const (
	publishRetries   = 2
	publishRetryWait = 250 * time.Millisecond
)

type Publisher struct {
	JetStream jetstream.JetStream
	Streams   []string
	Subjects  []string
}

func (c *Conn) Publisher(topology Topology) (*Publisher, error) {
	if err := topology.Validate(); err != nil {
		return nil, err
	}
	js, err := jetstream.New(c.Publish.NATS)
	if err != nil {
		return nil, fmt.Errorf("jetstream on the publish connection: %w", err)
	}
	publisher := &Publisher{
		JetStream: js,
	}
	for partitions := range topology.Partitions {
		publisher.Streams = append(publisher.Streams, topology.Stream(uint16(partitions)))
		publisher.Subjects = append(publisher.Subjects, topology.Subject(uint16(partitions)))
	}
	return publisher, nil
}

func (p *Publisher) Publish(ctx context.Context, partition uint16, data []byte, msgID string) (bool, error) {
	if !p.knows(partition) {
		return false, p.unknownPartition(partition)
	}
	ack, err := p.JetStream.PublishMsg(ctx, p.message(partition, data), p.options(partition, msgID)...)
	if err != nil {
		return false, Classify(err)
	}
	if err := p.acknowledgedByOwnStream(partition, ack.Stream); err != nil {
		return false, err
	}
	return ack.Duplicate, nil
}

func (p *Publisher) knows(partition uint16) bool {
	return int(partition) < len(p.Subjects) && int(partition) < len(p.Streams)
}

func (p *Publisher) unknownPartition(partition uint16) error {
	return &PublishError{
		Reason: ReasonUnexpected,
		Cause:  fmt.Errorf("%w: %d of %d", ErrUnknownPartition, partition, len(p.Subjects)),
	}
}

func (p *Publisher) message(partition uint16, data []byte) *nats.Msg {
	return &nats.Msg{
		Subject: p.Subjects[partition],
		Data:    data,
	}
}

func (p *Publisher) options(partition uint16, msgID string) []jetstream.PublishOpt {
	return []jetstream.PublishOpt{
		jetstream.WithMsgID(msgID),
		jetstream.WithExpectStream(p.Streams[partition]),
		jetstream.WithRetryAttempts(publishRetries),
		jetstream.WithRetryWait(publishRetryWait),
	}
}

func (p *Publisher) acknowledgedByOwnStream(partition uint16, stream string) error {
	if stream == p.Streams[partition] {
		return nil
	}
	return &PublishError{
		Reason: ReasonStreamMismatch,
		Cause:  fmt.Errorf("%w: acknowledged by %q, want %q", errForeignAck, stream, p.Streams[partition]),
	}
}
