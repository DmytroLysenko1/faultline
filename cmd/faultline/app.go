package main

import (
	"fmt"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/tokenscli"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const (
	commandAll  = "all"
	usageHead   = "usage: faultline all | ingester | processor | provision | "
	usageTail   = " | idle"
	exitOK      = int(rolestack.ExitOK)
	exitFailure = int(rolestack.ExitFailure)
)

var errUsage = fielderr.Refused(usageError{})

type usageError struct{}

func (usageError) Error() string {
	return usage()
}

func usage() string {
	return usageHead + commandTokens + " " + tokenscli.ActionNames() + usageTail
}

type process struct {
	Args           []string
	Lookup         lookupFunc
	ReadCgroup     func() ([]byte, error)
	SetMemoryLimit func(limit int64) int64
	Stdout         *os.File
	Stderr         io.Writer
	Hostname       func() (string, error)
	Notify         rolestack.Notify
}

func fail(stderr io.Writer, reason error) int {
	return failWith(stderr, reason.Error(), failureCode(reason))
}

func failureCode(reason error) int {
	return int(rolestack.RefusalCode(reason))
}

func exitWith(stderr io.Writer, code rolestack.ExitCode, refusal error) int {
	if refusal != nil {
		return failWith(stderr, refusal.Error(), int(code))
	}
	return int(code)
}

func failWith(stderr io.Writer, reason string, code int) int {
	if _, err := fmt.Fprintln(stderr, reason); err != nil {
		return exitFailure
	}
	return code
}
