package main

type lookupFunc func(name string) (string, bool)

type process struct {
	Lookup   lookupFunc
	Raw      lookupFunc
	Hostname func() (string, error)
}

func realMain(current *process) int {
	value, _ := current.Lookup("ORDER_FILE")
	node, _ := current.Raw("NODE_NAME")
	return len(value) + len(node)
}
