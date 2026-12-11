package main

type lookupFunc func(name string) (string, bool)

type process struct {
	Args     []string
	Lookup   lookupFunc
	Hostname func() (string, error)
}

func prepare() {}

func realMain(current *process) int {
	if current.Lookup == nil {
		return len(current.Args)
	}
	value, _ := current.Lookup("ORDER_FILE")
	return len(value) + len(current.Args)
}
