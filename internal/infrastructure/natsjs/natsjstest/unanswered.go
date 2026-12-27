package natsjstest

import "context"

func Unanswered[T any](ctx context.Context) (T, error) {
	<-ctx.Done()
	var nothing T
	return nothing, ctx.Err()
}
