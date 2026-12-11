package broken

func Kinds() map[bool]int {
	return map[bool]int{
		1 < 2:  1,
		1 >= 2: 2,
	}
}
