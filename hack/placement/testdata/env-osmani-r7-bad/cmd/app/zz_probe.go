package main

import (
	"os"
	"syscall"
)

func drainSeconds() string {
	return os.Getenv("DRAIN_SECONDS")
}

func expanded() string {
	return os.ExpandEnv("${DRAIN_SECONDS}")
}

func viaSyscall() string {
	value, _ := syscall.Getenv("DRAIN_SECONDS")
	return value
}
