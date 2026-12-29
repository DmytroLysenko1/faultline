package mixed

import (
	"context"

	"golang.org/x/sync/errgroup"
)

func Start() *errgroup.Group {
	group, _ := errgroup.WithContext(context.Background())
	return group
}
