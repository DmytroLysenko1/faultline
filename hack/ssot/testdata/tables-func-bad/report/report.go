package report

import "tablesfunc/kind"

func Titles() map[kind.Kind]string {
	return map[kind.Kind]string{kind.Slot: "slot game", kind.Wheel: "wheel game", kind.Crash: "crash game"}
}
