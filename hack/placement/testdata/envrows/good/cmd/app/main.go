package main

import "os"

const envTimeout = "APP_TIMEOUT"

type lookupFunc func(name string) (string, bool)

func value(lookup lookupFunc, name string) string {
	found, _ := lookup(name)
	return found
}

func main() {
	address := os.Getenv("APP_ADDR")
	if address == "" {
		_, _ = os.LookupEnv("APP_DEBUG_DUMP")
	}
	_ = value(os.LookupEnv, envTimeout)
	_ = os.ExpandEnv("$HOME")
}
