package main

import system "os"

func main() {
	system.Exit(realMain(&process{
		Lookup:   system.LookupEnv,
		Hostname: system.Hostname,
	}))
}
