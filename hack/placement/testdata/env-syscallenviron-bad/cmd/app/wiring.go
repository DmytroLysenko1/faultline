package main

import "syscall"

func drain() int {
	return len(syscall.Environ())
}
