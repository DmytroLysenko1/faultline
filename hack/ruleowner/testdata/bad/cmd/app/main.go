package main

import (
	"os"

	"example.com/faultline/limits"
)

func main() {
	if err := (limits.Options{Max: 1}).Validate(); err != nil {
		os.Exit(1)
	}
}
