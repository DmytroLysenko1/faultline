package main

import "os"

func main() {
	os.Exit(realMain(osProcess()))
}

func osProcess() *process {
	return &process{
		Lookup:   os.LookupEnv,
		Hostname: os.Hostname,
	}
}
