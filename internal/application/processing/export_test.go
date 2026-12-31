package processing

import (
	"context"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

func Restore(
	ctx context.Context,
	source checkpointSource,
	partition uint16,
	limits *topology.Limits,
	startedAt time.Time,
) (Restored, error) {
	request := &restoreRequest{
		partition: partition,
		limits:    limits,
		startedAt: startedAt,
	}
	return request.latest(ctx, source)
}
