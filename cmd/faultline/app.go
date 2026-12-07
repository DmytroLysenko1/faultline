package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/tokenscli"
)

const (
	commandAll  = "all"
	usageHead   = "usage: faultline all | ingester | processor | provision | "
	usageTail   = " | idle"
	exitOK      = int(rolestack.ExitOK)
	exitFailure = int(rolestack.ExitFailure)
	exitConfig  = int(rolestack.ExitConfig)
)

var errUsage = errors.New(usage())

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

func asConfigError(err error) error {
	return rolestack.ConfigRefusal(err)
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
