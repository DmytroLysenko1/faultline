package main

import (
	"context"
)

const commandIdle = "idle"

func idleCommand(current *process) int {
	ctx, stop := current.Notify(context.Background())
	defer stop()
	<-ctx.Done()
	return exitOK
}
