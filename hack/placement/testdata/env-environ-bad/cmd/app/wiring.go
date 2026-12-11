package main

import "os"

func drain() int {
	return len(os.Environ())
}
