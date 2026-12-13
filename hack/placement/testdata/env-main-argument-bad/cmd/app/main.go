package main

import "os"

func main() {
	os.Exit(realMain(&process{
		Lookup:   os.LookupEnv,
		Hostname: hostnameFrom(os.Getenv),
	}))
}
