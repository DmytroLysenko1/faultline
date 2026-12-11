package main

import (
	"os"
	"syscall"
)

const envName = "ORDER_FILE"

func main() {
	_, found := syscall.Getenv(envName)
	_ = os.Getenv(envName) + os.ExpandEnv("$"+envName) + os.Expand("$"+envName, os.Getenv)
	_, _ = os.LookupEnv(envName)
	_ = len(os.Environ()) + len(syscall.Environ())
	_ = found
	_ = drain()
}
