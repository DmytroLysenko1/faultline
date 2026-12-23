package otlp

import "time"

type watchdog struct {
	timer *time.Timer
	fired chan struct{}
}

func armWatchdog(limit time.Duration, onFire func()) *watchdog {
	fired := make(chan struct{})
	timer := time.AfterFunc(limit, func() {
		onFire()
		close(fired)
	})
	return &watchdog{
		timer: timer,
		fired: fired,
	}
}

func watched(limit time.Duration, onFire func(), act func() error) (fired bool, err error) {
	dog := armWatchdog(limit, onFire)
	defer func() {
		fired = dog.stop()
	}()
	return false, act()
}

func (w *watchdog) stop() bool {
	if w.timer.Stop() {
		return false
	}
	<-w.fired
	return true
}
