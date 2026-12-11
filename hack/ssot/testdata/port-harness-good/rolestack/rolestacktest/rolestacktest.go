package rolestacktest

import (
	"context"

	"example.com/faultline/rolestack"
)

type Serving struct {
	rolestack.Unit
}

func Started(ctx context.Context, unit rolestack.Unit) error {
	return rolestack.Start(ctx, unit)
}
