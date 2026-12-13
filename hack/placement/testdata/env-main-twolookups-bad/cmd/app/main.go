package main

import "os"

type hostSource struct {
	Lookup lookupFunc
}

func main() {
	hosts := hostSource{
		Lookup: os.LookupEnv,
	}
	os.Exit(realMain(&process{
		Lookup: os.LookupEnv,
		Hostname: func() (string, error) {
			name, _ := hosts.Lookup("NODE_NAME")
			return name, nil
		},
	}))
}
