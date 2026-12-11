package a

type Phase uint8

const (
	PhaseIdle Phase = iota
	PhaseRun
	PhaseStop
)

var phaseNames = [...]string{
	PhaseIdle: "idle",
	PhaseRun:  "run",
	PhaseStop: "stop",
}

func (p Phase) String() string {
	return phaseNames[p]
}
