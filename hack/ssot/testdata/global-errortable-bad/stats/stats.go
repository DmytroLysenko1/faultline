package stats

type classes map[string]int

func (classes) Error() string {
	return "classes"
}

var uploadClasses error = classes{
	"timeout": 1,
	"sealed":  2,
}

func ClassOf(name string) int {
	table, _ := uploadClasses.(classes)
	return table[name]
}
