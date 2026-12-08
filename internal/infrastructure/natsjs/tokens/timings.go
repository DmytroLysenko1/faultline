package tokens

import (
	"time"
)

const (
	clientSwitchAfter = 30 * time.Second

	settleTime    = 7 * time.Second
	defaultReload = 15 * time.Second
	defaultRetry  = 2 * time.Second
	defaultCheck  = 2 * time.Second
	defaultReread = 5 * time.Second

	reachableTail = " while NATS is reachable"
)

func DefaultDirectoryOptions() DirectoryOptions {
	return DirectoryOptions{
		ReloadInterval: defaultReload,
		RetryEvery:     defaultRetry,
		CheckTime:      defaultCheck,
		RereadTime:     defaultReread,
	}
}

func visibleWithin() time.Duration {
	options := DefaultDirectoryOptions()
	return options.ReloadInterval + options.CheckTime + options.RereadTime
}

func revokedWithin() string {
	return "every ingester refuses it within " + visibleWithin().String() + reachableTail
}

func acceptedWithin() string {
	return "every ingester accepts it within " + visibleWithin().String() + reachableTail +
		"; switch clients after " + clientSwitchAfter.String()
}
