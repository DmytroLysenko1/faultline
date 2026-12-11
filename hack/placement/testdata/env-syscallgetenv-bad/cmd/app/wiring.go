package main

import "syscall"

func drain() bool {
	_, found := syscall.Getenv("DRAIN_SECONDS")
	return found
}
