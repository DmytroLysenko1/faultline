package p

func names() []string {
	return []string{"a", "b"}
}

func Name(index int) string {
	return names()[index]
}

func Kept() int {
	return 1
}

func Dropped() int {
	return len(names())
}
