package main

import "os"

func main() {
	if _, err := os.Stat("x"); err != nil {
		os.Exit(1)
	}
}
