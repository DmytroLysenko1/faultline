package main

import "os"

func main() {
	os.Exit(realMain(&process{
		Lookup:   os.LookupEnv,
		Raw:      os.LookupEnv,
		Hostname: os.Hostname,
	}))
}
