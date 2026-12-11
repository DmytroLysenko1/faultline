package main

import "os"

func init() {
	prepare()
}

func main() {
	os.Exit(realMain(&process{
		Lookup:   os.LookupEnv,
		Hostname: os.Hostname,
	}))
}
