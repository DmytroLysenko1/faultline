package main

import (
	"context"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

const commandIdle = "idle"

func idleCommand() int {
	return idleUntil(signalNotify)
}

func idleUntil(notify rolestack.Notify) int {
	ctx, stop := notify(context.Background())
	defer stop()
	<-ctx.Done()
	return exitOK
}
