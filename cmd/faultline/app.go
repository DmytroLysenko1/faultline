package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
)

const (
	commandAll  = "all"
	usage       = "usage: faultline all | ingester | processor | provision | tokens init|issue|revoke|list | idle"
	exitOK      = int(rolestack.ExitOK)
	exitFailure = int(rolestack.ExitFailure)
	exitConfig  = int(rolestack.ExitConfig)
)

var errUsage = errors.New(usage)

type process struct {
	Args           []string
	Lookup         lookupFunc
	ReadCgroup     func() ([]byte, error)
	SetMemoryLimit func(limit int64) int64
	Stdout         *os.File
	Stderr         io.Writer
	Hostname       func() (string, error)
}

func fail(stderr io.Writer, reason error) int {
	return failWith(stderr, reason.Error(), failureCode(reason))
}

func failureCode(reason error) int {
	if natsunit.WiredWithoutWrites(reason) {
		return exitFailure
	}
	return exitConfig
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
