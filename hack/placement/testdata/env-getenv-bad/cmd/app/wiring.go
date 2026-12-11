package main

import "os"

func drain() string {
	return os.Getenv("DRAIN_SECONDS")
}
