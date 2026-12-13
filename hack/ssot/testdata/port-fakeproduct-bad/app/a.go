package app

import (
	"context"

	"example.com/c/store"
)

type Service struct {
	Out store.Writer
}

func (s *Service) Save(ctx context.Context) error {
	return s.Out.Write(ctx, nil)
}
