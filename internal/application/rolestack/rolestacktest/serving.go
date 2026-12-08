package rolestacktest

import (
	"context"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

type Serving struct {
	rolestack.Unit
	Serve func(sup rolestack.Supervisor)
}

func (s Serving) Start(_ context.Context, sup rolestack.Supervisor) error {
	s.Serve(sup)
	return nil
}
