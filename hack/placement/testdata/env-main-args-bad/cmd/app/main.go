package main

import "os"

func main() {
	os.Exit(realMain(&process{
		Lookup:   os.LookupEnv,
		Hostname: os.Hostname,
		Args:     os.Environ()[0:],
	}))
}
