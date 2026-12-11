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

func hostnameFrom(read func(string) string) func() (string, error) {
	return func() (string, error) {
		return read("NODE_NAME"), nil
	}
}
