package a

const (
	Publish = "publish"
	Feed    = "feed"
	Control = "control"
)

func Roles() map[string]int {
	return map[string]int{
		Publish: 1,
		Feed:    2,
		Control: 3,
	}
}
