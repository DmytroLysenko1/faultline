package main

import "os"

func main() {
	current := &process{
		Lookup: os.LookupEnv,
	}
	current.Hostname = func() (string, error) {
		value, _ := current.Lookup("NODE_NAME")
		return value, nil
	}
	os.Exit(realMain(current))
}
