package main

import (
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitrange"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	return gitrange.Tool{
		Name:  "docsdrift",
		Check: drift,
	}.Run(arguments, stdout, stderr)
}
