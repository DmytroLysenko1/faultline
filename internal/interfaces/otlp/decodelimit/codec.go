package decodelimit

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
)

var errNoDelegate = errors.New("proto codec is not registered")

const codecName = "proto"

type protoUnmarshaler interface {
	UnmarshalProto(wire []byte) error
}

type protoMarshaler interface {
	MarshalProto() ([]byte, error)
}

type Rejection struct {
	Cause  error
	Class  error
	Weight int64
}

type Codec struct {
	Buffers  mem.BufferPool
	weigher  *Weigher
	onReject func(rejected Rejection)
}

func NewCodec(buffers mem.BufferPool, weigher *Weigher, onReject func(rejected Rejection)) *Codec {
	return &Codec{
		Buffers:  buffers,
		weigher:  weigher,
		onReject: onReject,
	}
}

func (c *Codec) Name() string {
	return codecName
}

func (c *Codec) Marshal(value any) (mem.BufferSlice, error) {
	if message, ok := value.(protoMarshaler); ok {
		return marshal(message)
	}
	delegate, err := protoDelegate()
	if err != nil {
		return nil, err
	}
	return delegate.Marshal(value)
}

func (c *Codec) Unmarshal(data mem.BufferSlice, value any) error {
	target, ok := value.(protoUnmarshaler)
	if !ok {
		return c.delegateUnmarshal(data, value)
	}
	data.Ref()
	return c.DecodeAndFree(data, target)
}

func (c *Codec) DecodeAndFree(chunks mem.BufferSlice, target protoUnmarshaler) error {
	wire := chunks.MaterializeToBuffer(c.Buffers)
	chunks.Free()
	defer wire.Free()
	return c.decode(wire.ReadOnlyData(), target)
}

func (c *Codec) decode(wire []byte, target protoUnmarshaler) error {
	weight, err := c.weigher.Weigh(wire)
	if err == nil {
		err = unmarshal(wire, target)
	}
	if err != nil {
		class := classify(err)
		c.onReject(Rejection{
			Cause:  err,
			Class:  class,
			Weight: weight,
		})
		return class
	}
	return nil
}

func classify(err error) error {
	switch {
	case errors.Is(err, ErrTooHeavy):
		return ErrTooHeavy
	case errors.Is(err, ErrTooDeep):
		return ErrTooDeep
	}
	return ErrMalformed
}

func (c *Codec) delegateUnmarshal(data mem.BufferSlice, value any) error {
	delegate, err := protoDelegate()
	if err != nil {
		return err
	}
	return delegate.Unmarshal(data, value)
}

func unmarshal(wire []byte, target protoUnmarshaler) error {
	if err := target.UnmarshalProto(wire); err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	return nil
}

func protoDelegate() (encoding.CodecV2, error) {
	delegate := encoding.GetCodecV2(codecName)
	if delegate == nil {
		return nil, errNoDelegate
	}
	return delegate, nil
}

func marshal(message protoMarshaler) (mem.BufferSlice, error) {
	wire, err := message.MarshalProto()
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	return mem.BufferSlice{
		mem.SliceBuffer(wire),
	}, nil
}
