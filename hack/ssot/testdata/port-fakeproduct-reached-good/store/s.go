package store

import "context"

type Writer interface {
	Write(ctx context.Context, data []byte) error
}

type writerSource interface {
	Open(ctx context.Context) (Writer, error)
}

type Saver struct {
	Source writerSource
}
