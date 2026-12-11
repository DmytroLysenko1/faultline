package app

import (
	"context"

	"example.com/c/store"
)

type Files struct {
	Out store.Writer
}

func (f Files) Open(ctx context.Context) (store.Writer, error) {
	return f.Out, ctx.Err()
}

func Build(out store.Writer) store.Saver {
	return store.Saver{Source: Files{Out: out}}
}
