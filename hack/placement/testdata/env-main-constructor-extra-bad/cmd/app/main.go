package main

import (
	"os"
	"strings"
)

func main() {
	os.Exit(realMain(osProcess()))
}

func osProcess() *process {
	current := &process{
		Lookup:   os.LookupEnv,
		Hostname: os.Hostname,
	}
	extra, _ := current.Lookup("EXTRA_ARGS")
	current.Args = strings.Fields(extra)
	return current
}
