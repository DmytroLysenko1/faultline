package kind

type Kind string

const (
	Slot  Kind = "slot"
	Wheel Kind = "wheel"
	Crash Kind = "crash"
)

func Names() map[Kind]string {
	return map[Kind]string{Slot: "slot game", Wheel: "wheel game", Crash: "crash game"}
}
