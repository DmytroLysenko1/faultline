package main

import "os"

func main() {
	os.Exit(realMain(&process{
		Hostname: os.Hostname,
	}))
}
