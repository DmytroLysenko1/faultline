package main

import "context"

const commandIdle = "idle"

func idleCommand() int {
	return idleUntil(signalNotify)
}

func idleUntil(notify notifyFunc) int {
	ctx, stop := notify(context.Background())
	defer stop()
	<-ctx.Done()
	return exitOK
}
