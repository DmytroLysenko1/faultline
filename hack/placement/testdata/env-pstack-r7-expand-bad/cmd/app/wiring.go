package main

import (
	"os"
	"syscall"
)

func drainSeconds() string {
	value, _ := syscall.Getenv("DRAIN_SECONDS")
	return os.ExpandEnv("$GRACE_SECONDS") + value
}
