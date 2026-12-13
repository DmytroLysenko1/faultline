package main

import "os"

func drain() bool {
	_, found := os.LookupEnv("DRAIN_SECONDS")
	return found
}
