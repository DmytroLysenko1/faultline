package api

import (
	"context"

	"example.com/faultline/gen"
)

type Server struct {
	Handler gen.ServiceHandler
}

func (s *Server) Run(ctx context.Context) error {
	return s.Handler.Serve(ctx)
}
