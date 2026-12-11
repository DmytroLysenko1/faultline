package main

type lookupFunc func(name string) (string, bool)

type process struct {
	Lookup   lookupFunc
	Hostname func() (string, error)
}

func realMain(current *process) int {
	value, _ := current.Lookup("ORDER_FILE")
	return len(value)
}
