package store

import "context"

type Writer interface {
	Write(ctx context.Context, data []byte) error
}

type WriterSource interface {
	Open(ctx context.Context) (Writer, error)
}
