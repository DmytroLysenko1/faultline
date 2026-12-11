package wire

import (
	"example.com/n/ck"
	"example.com/n/proc"
)

func Build() *proc.Saver {
	return proc.New(ck.Sink{})
}
