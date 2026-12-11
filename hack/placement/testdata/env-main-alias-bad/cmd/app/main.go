package main

import "os"

func main() {
	lookup := os.LookupEnv
	os.Exit(realMain(&process{
		Lookup: os.LookupEnv,
		Hostname: func() (string, error) {
			name, _ := lookup("NODE_NAME")
			return name, nil
		},
	}))
}
