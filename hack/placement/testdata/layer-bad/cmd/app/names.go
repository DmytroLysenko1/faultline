package main

const envName = "ORDER_FILE"

type process struct {
	Lookup func(string) (string, bool)
}

func realMain(current *process) int {
	if _, found := current.Lookup(envName); found {
		return 0
	}
	return 1
}
