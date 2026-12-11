package main

import "os"

func drain() string {
	return os.Expand("$DRAIN_SECONDS", func(name string) string {
		return name
	})
}
