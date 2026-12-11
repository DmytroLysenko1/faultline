package main

import "os"

func main() {
	os.Exit(realMain(&process{
		Lookup: os.LookupEnv,
		Hostname: func() (string, error) {
			return os.Getenv("NODE_NAME"), nil
		},
	}))
}
