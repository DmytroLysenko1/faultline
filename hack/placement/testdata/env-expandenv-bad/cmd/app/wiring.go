package main

import "os"

func drain() string {
	return os.ExpandEnv("$DRAIN_SECONDS")
}
