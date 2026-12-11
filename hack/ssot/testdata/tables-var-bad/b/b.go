package b

import "example.com/v/a"

var labels = map[a.Phase]string{
	a.PhaseIdle: "idle",
	a.PhaseRun:  "run",
}

func Label(phase a.Phase) string {
	return labels[phase]
}
