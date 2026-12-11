package rolestack

import "context"

type Unit interface {
	Run(ctx context.Context) error
}

func Start(ctx context.Context, unit Unit) error {
	return unit.Run(ctx)
}
