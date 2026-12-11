package main

import "os"

var lookup = os.LookupEnv

func main() {
	os.Exit(realMain(&process{
		Lookup:   lookup,
		Hostname: os.Hostname,
	}))
}
